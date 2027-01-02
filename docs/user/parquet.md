---
type: Guide
title: "Parquet"
description: "Read and write Parquet data using the Python and C++ interfaces."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-23T14:15:35Z" }
---

# Parquet

The standard Python build includes the standalone Parquet reader and writer.
In C++, link `Quixote::parquet` and include `<quixote/parquet.h>`.

## Read, query and write

Run `examples/parquet_roundtrip.py` to filter two files together, append new rows from
memory with `union_all`, and write the combined rows to Parquet.

```python
--8<-- "examples/parquet_roundtrip.py"
```

`qe.scan_parquet(path, columns=["x", "y"])` (or `session.scan_parquet(...)`)
reads the footer and exposes those fields in that order. Include fields used by
filters as well as outputs. Omit `columns` to select every field. Use
`columns=[]` to count rows without reading value columns.

Some older programs wrote texts without a note in the file that they are text. Such a
column is a `BLOB`. `qe.scan_parquet(path, binary_as_string=True)` reads each of them as
text, and so do `read_parquet('path', binary_as_string => true)` in SQL and
`ParquetScanOptions::binary_as_string` in C++. A query fails if it returns one of these
texts and it is not valid UTF-8. For a single column, `decode(column)` in SQL gives the
same text, but more slowly.

Pass a single file, a directory of `.parquet` files, a glob pattern (`*`, `?`,
`[...]`, `**`), or a nonempty iterable of them to scan several files in order.
Glob matches and directory entries are sorted by path. Each path can be a string
or a path object such as `pathlib.Path`. You can also query files and globs
directly from [SQL](sql.md#query-parquet-files) with `FROM 'data/*.parquet'` or
`read_parquet(...)`.
Quixote reads each footer when you build the query and schedules row groups
across files when you run it. The fields that a query reads must have the same names and
types, or see [files whose columns differ](#files-whose-columns-differ). If any file allows
nulls in a field, the result allows nulls there.
Files of several programs can stand in one folder. Some, such as Polars, note 64-bit offsets
for text, bytes and lists. If one file does, the result has these types too, whatever the
order of the files.

Keep the files unchanged while their queries exist. A query raises an `OSError`
if a file it needs was rewritten, replaced or deleted after you built the query,
or if a file is rewritten in place while the query reads it. To update a file
that others may be reading, write a new one and rename it over the old one. A
running query then finishes with the old rows or raises the error, but it never
mixes the two. To read the new file, build the query again. A name registered with a
path does that for every statement. One registered with `scan_parquet(...)` keeps the
files it was built with. A new hard link to a file or other permissions do no harm.

Two changes can go unnoticed:

- A file without rows got some, and a `LIMIT` ends the query before it looks at that
  file again.
- Somebody wrote other values into a file and then set its old time of writing back. If
  its size and its footer are the same as before, the query reads the new values, or
  some old and some new ones.

A session keeps the footers that registering a path and its statements have read, up
to 64 MiB in all, or an eighth of the memory limit of the runtime if that is less. This
comes on top of that limit. Those go first that were not used for the longest time. The next
statement over the same files opens each of them to see whether it has changed, and
if one has, it reads all footers of these files again. So a registered path, a view
and `read_parquet(...)` always read the files as they are, and a pattern also finds
new ones. The footers of a file that has changed less than two seconds ago are not
kept. `metadata_logical_bytes` in `runtime.stats()` counts what is kept, and closing
the session gives it back.

`query.sink_parquet(path)` writes row groups without collecting the whole
result. The defaults are Zstd compression, 131072 rows per group and 8192 rows
per page. Use `compression="snappy"`, `"lz4"`, `"gzip"` or `"uncompressed"` to change the codec.
Zstd uses level 1, the fastest. Pass `compression_level=9`, or any level from 1 to 22,
for smaller files that take more time and memory to write. In SQL, write
`COPY t TO 't.parquet' (FORMAT PARQUET, COMPRESSION_LEVEL 9)`.
To write split-block Bloom filters for unsorted whole-number, text or binary columns,
pass `bloom_filter_columns=["id"]` (in SQL, `BLOOM_FILTER_COLUMNS (id)`). By default no
Bloom filters are written. `bloom_filter_false_positive_ratio` sets the target false
positive ratio (default `0.01`), and `bloom_filter_max_bytes` caps each column chunk's
bitset up to `8 MiB` (default `1 MiB`). When memory is very tight, the writer omits a
chunk's filter rather than failing the write and counts it in `bloom_filters_omitted`.
Set `row_group_rows` and `page_rows` to positive sizes with at least as many rows
per group as per page. Columns with long texts, blobs or lists get fewer rows per page, so
that a page has about 16 MiB at most. A dictionary takes at most as much space as two pages without
one, so larger pages allow dictionaries with more values. With little memory left, the
writer does without one. The writer closes the temporary file before publishing
it. To replace an existing destination, pass `overwrite=True`. The new file then has
the permissions of the old one and its group, but it belongs to you. If you cannot give it
that group, others may do only what all of them could do before. If the old file has an ACL
or you may not read it, the new one has permissions for you only. A link is replaced and
not followed.

In C++, pass a path or a `std::vector<std::string>` of paths to `ScanParquet`. Write with
`WriteParquet(query, path, write_options, execution_options)`.

A C++ program can also read a file whose bytes it has in memory, for example after a
download. Pass a list of `ParquetFile`. Each entry is a path or a file from `MemoryFile`:

```cpp
auto bytes = std::make_shared<const std::vector<std::byte>>(Download(url));
session.RegisterQuery("sales", quixote::ScanParquet(session, {
    {.path = "sales-1.parquet"},
    {.file = quixote::MemoryFile(*bytes, bytes, url)}}));
```

The second argument of `MemoryFile` owns the bytes, and each query made from the file keeps
it alive. The bytes do not count toward `memory_limit` and appear in
`MemoryStats::imported_logical_bytes`. The third argument is a name for error messages. A path in this list is one file, taken as
it is written: no directory and no pattern.

If a file is in an object store, your program can read only the parts that a query needs. Derive a
class from `RandomAccessFile` and pass an object of it as `.file`:

```cpp
class StoredObject final : public quixote::RandomAccessFile {
 public:
  explicit StoredObject(Version version) : version_(std::move(version)) {}
  uint64_t size() const override { return version_.size; }
  std::string name() const override { return version_.url; }  // For error messages.
  std::size_t ReadAt(uint64_t offset, std::span<std::byte> to, const quixote::CancelToken& cancel) override {
    auto request = Get(version_, offset, to);  // Of your client for the store.
    const auto stop = cancel.OnCancel([&] { request.Abort(); });
    return request.Wait();  // How many bytes it got.
  }

 private:
  const Version version_;
};
```

- **One version.** The bytes must never change. If the store can replace the object, ask for the
  version that you opened, and throw if the store has another one.
- **Threads.** Quixote calls `ReadAt` on several threads at once: up to 32 for each scan, or one for
  each CPU thread if that is more. If the requests take 1 ms or longer, a query that reads many row
  groups waits for up to 32 of them at a time, also with few CPU threads. It needs 32 MiB of its
  memory limit for each, and with many queries at once each waits for fewer. A stream that can give
  its first rows early begins with one for each CPU thread and gets to more as you take batches.
  With `max_contexts` you set the number yourself. `ReadAt` can take as long as it needs, and other
  queries go on meanwhile. But it must not wait for a query of the same runtime. `size()` and
  `name()` must not wait at all.
- **Memory.** Write only to `to`, and only until `ReadAt` returns. A request that still runs after
  that must not write there any more.
- **Errors.** Throw any exception. The query fails with it as it is. Fewer bytes than asked are an
  error too.
- **Cancelling.** `cancel` tells when nobody needs the bytes any more, also because a `LIMIT` has
  enough rows. Return or throw soon, because the query waits for that. See
  [Cancel a lookup that waits](cpp.md#cancel-a-lookup-that-waits) for the callback.
- **Footers.** `ScanParquet` reads the footers of all files before it returns, up to 16 at the same
  time. Mostly the last 64 KiB of a file are enough for that. Quixote does not look at the start of a
  longer file, so damage there can stay unnoticed. `Session::Cancel()` and `Session::Close()` end
  these reads as well.
- **Large requests.** Quixote asks for all that a query needs of a row group in few requests of up to
  8 MiB, or of one page if that is longer. Columns that lie close to each other share a request, which then also brings what is between
  them: at most 1 MiB, and in requests of more than 128 KiB never more than what is needed. A column
  that is only needed for rows that pass a filter comes later, unless it is small and lies close by.
- **Memory.** What was read ahead counts toward the memory limit of the query. It takes at most
  16 MiB for each context. When a context starts to read, it aims at its share of a quarter of the
  memory that the query has left at that time. The query gives this memory up when it needs it for
  something else, except for a call of `ReadAt` that still runs. With too little memory, Quixote asks
  for one page at a time.

An entry can also hide rows of its file. Table formats such as Iceberg and Delta Lake do not
write a file again when they delete a few of its rows. They keep the positions of these rows:

```cpp
session.RegisterQuery("sales", quixote::ScanParquet(session, {
    {.path = "sales-1.parquet", .hidden = {{0, 3}, {17, 18}}}}));  // Rows 0 to 2, and 17.
```

Rows count from 0 in each file, and the end of a range is not in it. The ranges are in order
and do not overlap. A query gives what it would give if the file did not have these rows. A value
that cannot be cast does no harm in such a row, and the row counts of `EXPLAIN ANALYZE` and of
a profile leave them out. Each range takes 16 bytes of memory, so a million single rows take
16 MB. This memory does not count toward `memory_limit`.

The files of such a table are from different times. A column may have had another name when an
old file was written, or a column that was dropped may have had this name. So name the columns
of the table and give each its field ID:

```cpp
session.RegisterQuery("sales", quixote::ScanParquet(session, files, {.columns = {
    {.name = "id", .type = quixote::Type::Int64, .field_ids = {1}},
    {.name = "price", .type = quixote::Type::Float64, .field_ids = {9}}}}));
```

Quixote looks for the IDs in each file and does not care about the names there. A file that has
no IDs is an error and never a guess. A struct, list or map also needs the IDs of the fields
inside it: a list has one for its items, and a map has one for its keys and one for its values.
If you leave out all IDs, the names find the columns. With `columns`, the list of files can be
empty: the table has no rows then.

Some files of such a table can have no IDs, because another program wrote them before they came
into the table. The catalog knows what their names mean, and you pass that on with the file:

```cpp
auto ids = std::make_shared<const quixote::ParquetFieldIds>(
    quixote::ParquetFieldIds{.by_name = {{{"id"}, 1}, {{"cost"}, 9}}});
session.RegisterQuery("sales", quixote::ScanParquet(session, {
    {.path = "sales-1.parquet"}, {.path = "from-spark.parquet", .field_ids = ids}}, {.columns = {
    {.name = "id", .type = quixote::Type::Int64, .field_ids = {1}},
    {.name = "price", .type = quixote::Type::Float64, .field_ids = {9}}}}));
```

This is the name mapping of Iceberg, and it only counts for files without any ID. A mapping of
DuckLake also counts for files whose own IDs mean something else. Set `.always = true` for it.
A field that is not in the mapping is no column of the table. The path of a field inside a
struct has several names, such as `{"address", "city"}`. If the file has a value in `values`
(see below) for a column that only the mapping finds, that value counts.

A column can be younger than a file. Say with `missing` which value the rows of such a file
have. If the value is another one for each file, as with the partitions of Hive and of most
Delta tables, give it with the file:

```cpp
session.RegisterQuery("sales", quixote::ScanParquet(session, {
    {.path = "country=PT/1.parquet", .values = {{"country", quixote::Value::Utf8("PT")}}},
    {.path = "country=NZ/1.parquet", .values = {{"country", quixote::Value::Utf8("NZ")}}}}, {.columns = {
    {.name = "id", .type = quixote::Type::Int64},
    {.name = "country", .type = quixote::Type::Utf8},
    {.name = "discount", .type = quixote::Type::Float64, .missing = quixote::Value::Float64(0.0)}}}));
```

`quixote::Value::Null(type)` stands for NULL. A file that has the column gives its own values,
unless only a mapping by name finds it there. A file without a column that has no value either
is an error. A condition on such a column, such as `country = 'PT'`, skips the other files
without reading their rows. A text can have up to 1 MiB. A struct, list or map cannot be
missing yet.

To change or delete single rows, a catalog has to know where they are. Name two more columns for
that:

```cpp
session.RegisterQuery("places", quixote::ScanParquet(session, files, {
    .columns = {{.name = "id", .type = quixote::Type::Int64}},
    .file_number_column = "file", .row_number_column = "row"}));
```

`file` is the place of the file in the list, and `row` that of the row in its file. Both count from
0, as in `hidden`, and hidden rows count too. So the numbers stay the same whatever a query leaves
out. They never come from a file, even if it has a column with that name. They need no reads, and a
condition on them skips the files and row groups that cannot match. The
[guide for C++](cpp.md#let-update-and-delete-change-your-tables) has a whole example.

A column can also have got a wider type. An older file may have a narrower one if every value
fits without a decision:

| In the table | In a file |
| --- | --- |
| `Int64`, `Int32`, `Int16` | a signed integer with fewer bits |
| `UInt64`, `UInt32`, `UInt16` | an unsigned integer with fewer bits |
| `Float64` | `Float32` or FLOAT16 |
| `Decimal128(p, s)` | a decimal with fewer digits and the same scale `s` |

This holds for the fields of a struct, list or map too. Any other type is an error, such as a
date where the table has a timestamp. Scan such files on their own and cast the column.

Old files can have timestamps as INT96, which says neither a unit nor a time zone. They fit any
`Timestamp` of the table. Digits that it has no place for are cut off.

This part of the interface is experimental.

### Write to your own storage

A C++ program can take the bytes itself, for example to upload them. Derive a class from `OutputFile` and give an
object of it to `WriteParquet` instead of a path. You get back what a catalog wants to know about the file.

```cpp
--8<-- "examples/cpp/parquet_upload.cc"
```

The program prints `rows=3 parts=1 visible=1`, `id: id=1 nulls=0 from 1 to 3` and
`price: id=2 nulls=1 from 7.25 to 20.50`. This interface is new and can still change.

- **Calls.** `Write` and `Finish` run on an I/O thread, one after the other. If one is slow, the query waits, and its
  memory does not grow. But other queries need I/O threads too: give the runtime one more than you have uploads at the
  same time (`RuntimeOptions::io_threads`). Neither call may wait for another query of the same runtime.
- **Errors.** Every write ends with one call of `Finish` or one of `Abandon`, also if it fails before the first byte.
  The caller of `WriteParquet` gets the first error. If that is an exception of yours, it arrives unchanged. If `Finish`
  throws, the caller always gets that exception, and `Abandon` is not called: only you can find out whether the file is
  there.
- **Cancel.** The token tells when nobody needs the file any more. Stop waiting then. Once `Finish` has returned, the
  file counts as written, even if a cancel came at the same time.
- **Skip files.** No value lies outside `min` and `max`, so a query for larger values can skip the file. There is one
  exception. The limits do not count NaN, and `price > 5` is true for NaN, so look at `nans` first. Without a limit you
  know nothing. `min_exact` and `max_exact` say whether the column has this very value: texts of more than 256 bytes
  have a shorter limit, and limits of floating-point numbers are never exact.
- **Field IDs.** `field_ids` numbers the columns, so that a lake finds them after a rename. Give one list for each
  column: its own ID, then those of the fields inside it. A list of numbers has two IDs: its own and that of its element.
  A map has its own and those of its key and its value.
- **Disk.** The writer keeps page indexes of more than 64 KiB in a temporary file on the local disk until the end. With
  a memory limit below 64 MiB, it does so with all of them.

## Files whose columns differ

A data set that grows over years often has other columns in its later files: a new one, a
`DOUBLE` that was a `BIGINT`, or `Airport_fee` in place of `airport_fee`. In SQL this only
matters for a query that reads such a column. `SELECT count(*) FROM 'trips/*.parquet'` always
works. `sum(riders)` fails if `riders` has two types, and the error names both files and both
types. Names that differ in upper and lower case only are one column, with the name that it
has in the first file. But if any of the files has two such names, each of them is a column of
its own.

With `union_by_name` the columns of all files are read together:

```sql
SELECT year(pickup) AS year, sum(riders) AS riders
FROM read_parquet('trips/*.parquet', union_by_name => true)
GROUP BY year;
```

In Python, write `qe.scan_parquet("trips/*.parquet", union_by_name=True)`, and in C++ set
`ParquetScanOptions::union_by_name`. Then

- a column is `NULL` in the rows of a file that does not have it. This does not work for
  lists, structs and maps yet, so a query that reads one of them fails.
- a column with several types gets the one that `UNION ALL` gives it: the wider integer, a
  `DECIMAL` for an integer beside one, for two with other digits and for `UBIGINT` beside a signed
  integer, `DOUBLE` for an integer beside a floating-point number, the finer unit of two timestamps or
  times, or a timestamp for a date beside one. Lengths of time get the finer unit as well.
- a column that has no values in a file, and so no type, gets the type that it has in the others.
- numbers never change without a word. If a file has 9007199254740993 and the column is a
  `DOUBLE`, which would make it 9007199254740992, a query that reads it fails. A file is read in
  pages, so it can fail as well if a condition leaves out that very row.

Text beside a number, a decimal beside a floating-point number, decimals that need more than 38
digits together, and lists, structs or maps with other types inside have no common type here.
Read these files apart, and cast the column in one of them:

```sql
SELECT CAST(code AS VARCHAR) AS code FROM 'old/*.parquet'
UNION ALL
SELECT code FROM 'new/*.parquet';
```

`scan_parquet` without `union_by_name` needs `columns` if some of the columns differ, and fails
without them.

## Folders such as `year=2024`

Many tools split a data set into folders that say what is in them, as in
`trips/year=2024/month=05/a.parquet`. With `hive_partitioning`, each such folder is a column with the
same value in all rows of the file:

```sql
SELECT year, count(*) AS trips
FROM read_parquet('trips/**/*.parquet', hive_partitioning => true)
WHERE year >= 2023
GROUP BY year;
```

In Python, write `qe.scan_parquet("trips/**/*.parquet", hive_partitioning=True)`, and in C++ set
`ParquetScanOptions::hive_partitioning`. The columns come behind those of the files, and in Python
`columns=["year", "distance"]` can name them too. A condition on them skips the data of the other
files, which the [profile](profiling.md) counts as skipped row groups. It still opens each file to
read its description.

- **Types.** The values of all files decide. If all are whole numbers, the column is a `BIGINT`. If all
  are dates such as `2024-05-31`, it is a `DATE`. Anything else is text. So one folder
  `year=unknown` beside `year=2024` makes all of them texts.
- **Zeros in front.** `month=05` is the text `'05'`, because a postcode `01234` looks the same.
  Write `month = '05'` or `CAST(month AS BIGINT) = 5`. If a month without such a zero is all there is,
  as in `month=12`, it is a number.
- **Missing values.** The folder `k=__HIVE_DEFAULT_PARTITION__` stands for `NULL`. Signs written as
  `%2F` are read as what they stand for, here a slash.
- **The files have a column with that name too.** You get the value of the folder.
- **Paths that differ.** A query fails if one path has a folder `year=...` and another has none. With
  `union_by_name => true` as well, `year` is `NULL` there. It still fails if such a file has a column
  `year` of its own, because you would not see its values.

Only folders count, not the name of the file, and only those with one `=`.

## Supported files

Struct, List, LargeList and Map can contain any supported scalar or nested
type. A null struct, a struct with all-null fields, an empty list and a list
with one null element each retain their meaning. Select a top-level column
by name to read its children together. A filter on a sibling scalar column
can skip whole row groups before reading those children.

A query that needs one field of a struct, as in `SELECT sum(shop.size) FROM 'visits.parquet'`,
reads this field and not the rest of the struct. This is also so for a field of
a struct in a struct, such as `shop.address.city`, for a field that is a list or
a map, and if a join, a view or a `LIMIT` stands between the file and the field.
The whole struct is read if the query needs all of it, as with `SELECT shop` or
`GROUP BY shop`.

The same goes for the structs in a list. `tags[1].name`, `[t.name FOR t IN tags IF t.n > 5]` and
`t.name` from `unnest(tags) AS u(t)` read the fields `name` and `n` of the elements and no others,
and `len(tags)` reads the smallest one. The structs in a map are always read whole.

The writer uses standard Parquet LIST and MAP annotations. The reader also
accepts older two-level lists and bare repeated fields. Embedded Arrow
schema metadata preserves LargeList, LargeUtf8, LargeBinary and the sorted
map key flag. Readers that ignore this metadata use their own offset widths.
A list, struct or map is read in pieces of about 1 MiB, and of one row at least. So the
first rows of a large row group take little time and memory. To get to one row in the
middle, the pages before it still have to be read, and smaller row groups spare that.
Each field of a struct keeps one page in memory.

A file can also have columns of a type that is not in this table, such as the
INTERVAL of Parquet with its months. SQL reads the other columns, and a query that needs such
a column fails and names it. `SELECT *` needs all of them. Leave some out with
`SELECT * EXCLUDE (name)`, or name the columns that you want. In Python and C++, pass the columns to read to the scan.

| Feature | Reader | Writer |
| --- | --- | --- |
| Boolean, all signed and unsigned integer widths, Float32, Float64, Utf8, Date32 | Required or optional fields | Preserves field nullability |
| FLOAT16 | Reads as Float32 | Not written |
| INT32 with UNKNOWN annotation, for columns that are NULL in every row | Reads as Int32, the type of an untyped `NULL` in SQL | Not written |
| Binary, LargeBinary | Unannotated BYTE_ARRAY, and unannotated FIXED_LEN_BYTE_ARRAY as Binary | BYTE_ARRAY |
| JSON, ENUM, BSON | BYTE_ARRAY with JSON or ENUM annotation reads as text, and with BSON annotation as Binary | Not written |
| UUID | FIXED_LEN_BYTE_ARRAY(16) with UUID annotation, as text: see below | Not written. The text is a string column. |
| LargeUtf8 | BYTE_ARRAY with STRING or UTF8 annotation | BYTE_ARRAY with STRING annotation |
| Date64 | Parquet DATE reads as Date32 | INT32 with DATE annotation. Values must be midnight and fit Date32. |
| Timestamp | INT64 with TIMESTAMP(MILLIS, MICROS or NANOS), legacy TIMESTAMP_MILLIS or legacy TIMESTAMP_MICROS. Values keep the unit of the file, so none loses digits. INT96, from older versions of Impala, Hive and Spark, reads as microseconds without a time zone. Further digits, which files of Impala and Hive can have, are cut off. | INT64 with TIMESTAMP(MILLIS, MICROS or NANOS), preserving the unit and whether it is in UTC. Another time zone is an error. Parquet has no seconds, so `TIMESTAMP(0)` is written in milliseconds, and a value too large for that is an error. |
| Time | INT32 with TIME(MILLIS), INT64 with TIME(MICROS or NANOS), legacy TIME_MILLIS or legacy TIME_MICROS. Values keep the unit of the file. Whether the file marks them as UTC makes no difference. | INT32 with TIME(MILLIS), INT64 with TIME(MICROS or NANOS), marked as local and not as UTC. `TIME(0)` is written in milliseconds. A value outside of the day is an error. |
| Duration, the `INTERVAL` of SQL | INT64, if the Arrow schema in the file says so, as in files from PyArrow, Polars and pandas. Without that schema, as for other readers, it is a number, and so it is if only some files of a table have one | INT64, with the Arrow schema beside it. The unit is kept |
| Decimal128 | Annotated INT32, INT64 or fixed-length bytes (1 to 16) | Chooses physical storage by precision |
| Boolean encoding | PLAIN and RLE | PLAIN |
| PLAIN and dictionary | Reads both for the other supported types, including dictionary fallback | PLAIN for all supported types. Dictionary for Int8, Int16, Int32, all unsigned integers, Float32, Float64, strings, bytes, Date64, Time and Timestamp when smaller. It covers a whole row group, inside lists and structs only the values of the first page |
| BYTE_STREAM_SPLIT | FLOAT, DOUBLE, FLOAT16, INT32, INT64 and fixed-length bytes | For Float32 and Float64 pages without dictionary encoding, uses BYTE_STREAM_SPLIT when it compresses smaller than PLAIN |
| DELTA_BINARY_PACKED | INT32 and INT64 storage, including dates and integer-backed decimals | Can choose delta when that is smaller than PLAIN: integers, Date32, Date64 and Timestamp, also inside lists, structs and maps, and top-level decimals with up to 18 digits. With little memory left, a page can stay PLAIN |
| DELTA_BYTE_ARRAY and DELTA_LENGTH_BYTE_ARRAY | Both offset widths for strings and bytes. Bytes of a fixed length and UUIDs with DELTA_BYTE_ARRAY only | Can choose either |
| Data pages | V1 and V2 | V2 |
| Compression | Uncompressed, Zstd, Snappy, LZ4_RAW, Gzip, Brotli | The same codecs except Brotli |

A UUID column reads as text in lower case with hyphens, such as
`12345678-90ab-cdef-1234-567890abcdef`. Write UUIDs in a query in the same way, because
upper case, braces or a UUID without hyphens match nothing. Use `lower` for a column of
another table that has them in upper case.

A string column must hold valid UTF-8, also inside lists and structs. Quixote
checks every string that a query takes from the file, and raises an error that
names the column and the file. Damaged text that a query uses only in a filter,
or only for `octet_length`, may raise no error. Binary columns can hold any bytes.

Some writers add a checksum to each page. Quixote does not look at it, so damage inside a
page can give wrong values without an error.

A decimal column of up to 18 digits must hold values that fit in 64 bits. If a query
reads one that does not, it raises an error that names the column and the file.

Parquet stores dates in whole days. Writing a non-midnight Date64 raises an
error. To discard the time explicitly, cast the column to Date32 before writing.

The `"lz4"` option uses raw LZ4 blocks. The reader rejects LZO and the older
Hadoop-framed LZ4, and its error names the codec.

The writer requires at least one output field. Encryption and external column
files are unsupported.

## When a scan can skip data

- Row-group null counts and usable min/max bounds can rule out entire groups
  before the scan reads their pages. For example, a date range can exclude a
  group whose latest date is too early. Quixote writes null counts for every
  column, and bounds for every type. A group has no bounds for a column that holds
  only nulls or only NaNs, and some very long values have no maximum (see below).
  Unsigned pruning uses type-ordered bounds. Floating-point bounds
  exclude NaNs. The scan keeps groups that may contain a NaN matching the filter.
- All of this is the same for a field of a struct that the scan reads alone, as in
  `WHERE shop.size = 42`. Lists, maps and whole structs have no bounds.
- Bounds of INT96 timestamps are not used, because programs wrote them in different orders.
  A dictionary without any value that passes the filter still lets the scan skip its pages.
- Bounds of a text also decide conditions on its beginning, such as
  `left(code, 2) = '17'`. For `substr(name, start, length)`, the smallest and
  the largest text have to agree on all characters before `start`.
- A condition on a converted column counts as one on the column, also if a view or a subquery
  converts it: `ts::DATE = DATE '2024-05-05'`, `date_trunc('month', ts) >= DATE '2024-01-01'`,
  `year(ts) = 2024`, or `n * 10 + 3 > 73`. The conversion has to keep or reverse the order, and
  its result has to fit the type for every value. For `n + 1` of an `INTEGER` that is always so.
  For a `BIGINT`, as in `epoch_ms(seconds * 1000)`, the smallest and largest value in the files
  decide. If a row group has no such statistics, or a value would overflow, every row is
  converted. Timestamps with a time zone do not count.
- If the statistics show that a filter is true for every row that the other
  filters leave, the scan drops it. It then reads the column only if the query
  needs it elsewhere, and a damaged page in it stays unnoticed.
- `SELECT min(column), max(column)` without a filter reads no data of row groups whose
  statistics have the two values. That is also so for something that only rises or only falls with
  the column, such as `min(ts::DATE)`, `max(year(ts))` or `max(10 - small::BIGINT)`. If they are
  known for some columns of a row group, the scan reads only the others there.
- For a `REAL` or `DOUBLE` the two values are not enough, because statistics leave out NaN, which
  is the largest value here. They count if the file says that it has no NaN, as files of
  Quixote and DuckDB do, or if the dictionary of the column shows it, as in most files of Arrow
  and pandas. The scan then reads only the dictionary. Otherwise it reads the column.
- If a query needs a column only for `count(column)`, the scan does not read it in
  row groups without a NULL there, as the statistics tell. Damaged data in it stays
  unnoticed too. So use another function, such as `max(length(name))`, to check that a
  text column can be read.
- Quixote cuts text and binary bounds after 256 bytes and marks them as inexact.
  A cut minimum is a prefix of the value. A cut maximum is a prefix whose end is
  raised, so it still sorts after the value. If one row group has no such prefix,
  as with 300 bytes of `0xFF`, the column has no maximum in any row group.
- Quixote writes a page offset index for each column and a column index with
  per-page bounds and null counts. Long page bounds are cut in the same way. It
  omits the column index when the column chunk contains a NaN, or when a page has
  no such maximum. A selective filter can use these indexes to skip pages in the
  filter and projected columns, even when their page boundaries differ. Unfiltered
  scans skip the indexes.
- On dictionary-encoded Utf8 pages, the scan can test dictionary entries for
  equality, membership or a string pattern and filter rows by dictionary ID.
  It can still evaluate the predicate when a later page uses plain encoding.
  Any other condition on one Utf8 column, such as `upper(name) LIKE 'A%'`, is
  evaluated once for each dictionary entry that a selected row uses.
- If no entry of a dictionary passes the filter, the scan skips the pages that
  use it and the same rows in the other columns. This makes a search for a rare
  value fast, for example `WHERE user_id = 42`, also when statistics cannot help.
- `LIKE` skips row groups and pages by the text before its first `%` or `_`, as in
  `key LIKE 'evt-049-%z'`, also with `ESCAPE`. A regular expression that begins with `^` does the
  same by the text that follows, as in `regexp_matches(key, '^evt_049_.*z$')`. Neither works where
  case is ignored, as in `ILIKE`, or if the pattern begins with a wildcard.
- For `=` and `IN` on whole numbers, texts and bytes, the scan also uses the
  Bloom filters of a file, if it has any, and skips row groups that cannot have
  the value. DuckDB writes them by itself for columns with a dictionary, PyArrow
  with `bloom_filter_options`. A filter written with wrong bits loses rows just
  as wrong statistics do.
- Inner and semi joins on Int32, Int64 or Date32 keys can pass a runtime
  filter from the right input to the left scan. The scan can skip groups
  outside the key range and discard rows before reading other columns.
- A comparison with the value of a subquery works like one with a constant, as in
  `WHERE ts >= (SELECT max(ts) - INTERVAL 7 DAY FROM trips)`. The subquery runs first, and the
  scan then skips what cannot match. That is also so for a table that turns out to have one row,
  as in `FROM trips, settings WHERE ts >= settings.since`. The condition can convert the column, as
  in `ts::DATE = (SELECT max(ts)::DATE FROM trips)`. In a join it works for the tables on both
  sides.

A surviving row may still require reading and decompressing a whole page.
A large page or dictionary can exceed the query's memory budget.

## Run TPC-H Q6

From the source tree, run the shipped query on the small lineitem fixture:

```sh
uv run --no-sync python examples/tpch/q6.py tests/fixtures/tpch_q6.parquet
```

The fixture returns one Decimal128 revenue value, `19.0000`. Pass your own
lineitem file in place of the fixture to run the query on its date, quantity, price and discount columns.

```python
--8<-- "examples/tpch/q6.py"
```
