---
type: Reference
title: "Arrow interchange"
description: "Arrow C Data, C Stream, and optional Arrow C++ adapter contracts."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-22T09:46:10Z" }
---

# Arrow interchange

Link `Quixote::interchange` and include `<quixote/interchange.h>` to use
Quixote's Arrow C Data and C Stream bridge. The archive contains the private,
namespaced nanoarrow C bundle and links `Quixote::core`. It does not require
libarrow, Python, or TBB. `<quixote/c_abi.h>` also compiles as C11 and uses the
canonical C Data and C Stream guards.

```cpp
// c_schema and c_array are live producer-owned C Data structs.
auto batch = quixote::ImportArray(&c_schema, &c_array);
auto table = quixote::Table::FromBatches(batch.schema(), {batch});
auto result = session.FromTable(table)
    .Select({quixote::Col("x").Sum().Alias("total")}).Collect();
ArrowArrayStream output{};
quixote::ExportTable(result, &output);
// Pass output to a C Stream consumer; that consumer releases it and its arrays.
```

## Imports

`ImportArray` consumes both input structs only after validation and native-owner
allocation succeed. On success, both release pointers are null. On exception,
both structs remain the caller's responsibility. The schema is copied and
released, while the array's original release callback runs when its last
retained owner dies.

`ImportStream` obtains and validates a cached schema without pulling data. It
consumes the stream only on success and supplies a one-shot `BatchSource`.
Failure before transfer leaves the stream live, although its get_schema callback
has run and the temporary schema has been released.

Inputs can be a record-batch struct with flat primitive children or one
primitive array. Supported types are Int32, Int64, Float64, Utf8, Boolean,
Date32, and Decimal128. Utf8 uses 32-bit offsets. An unnamed primitive becomes a
column called `value`. Struct field names, including an empty name, are
preserved, and duplicate column names are rejected. Dictionary, extension, and
nested columns and null struct rows are unsupported. Non-nullable fields
containing nulls are rejected. Schema and field metadata preserve binary values,
key order, and duplicate keys. Primitive input metadata belongs to its field.
Exports always use a struct root.

Imports honor parent and child offsets, unknown null counts, and exact bitmap
tails. Int64 kernels read unaligned data with memcpy. The C ABI has no buffer
capacity or mutability declaration, so producers must supply accessible,
conforming, immutable data until release. Validation checks supported layout and
logical extents, but cannot establish whether arbitrary foreign pointers are
readable or whether another producer thread is mutating them. Supported buffers
are borrowed without a copy. Identical address and extent views within an import
share a native owner. Reported imported lengths are not physical allocation
capacities.

## Exports

`ExportArray` creates independent schema and array release owners. Both output
structs must be empty. If construction throws, neither output is live.

`ExportStream(query.Stream(), &output)` uses the query's bounded, one-batch
slot. Each pull transfers output out of the working budget through the native
stream. Previously returned arrays never have to be released for the next pull
to run.

`ExportTable` iterates an already completed table. Exported schemas and arrays,
including a moved child array, survive release of their parent stream and close
of the runtime. Consumers must release each returned root individually and mark
moved structs released, as required by C Data.

## C Stream callbacks and cancellation

One consumer serializes a stream's callbacks, including release. `get_schema`
and `get_next` return errno values and leave the output release pointer null on
error. EOF is a successful `get_next` with a null release pointer. After
`get_next` fails, further pulls report the same terminal error. `get_last_error`
returns a pointer to a message valid until the next stream callback. Diagnostic
allocation failure uses a static literal and preserves the original errno.
`release` returns void. Every exported callback contains native exceptions.

Imported streams release their producer at EOF, error, or cancellation. Because
C Stream has no interrupt callback, cancellation cannot interrupt a blocked
foreign `get_next`, and release waits until that accepted call returns.
Cancellation while idle releases the producer directly. The cached C schema is
released at the same terminal boundary, while copied native schema data and
returned arrays have independent lifetimes. Dropping an exported query stream
cancels and drains accepted engine work. Cleanup never throws across C.

The native and C consumer tests use independent producer structs and literal
values. They cover malformed producers, retained output, unaligned and offset
buffers, failed allocation at each C++ import and export allocation point, a
caller unable to allocate an error message, and all engine-to-errno mappings.
The Python API also exercises capsule transfer and PyArrow/Polars consumers (see
`api.md`). This is ownership and correctness qualification, not a throughput
result.

## Official Arrow C++ adapter

Build with `QUIXOTE_BUILD_ARROW_ADAPTER=ON` against an explicitly supplied Arrow
SDK. Installed consumers request the component and link its static archive:

```cmake
find_package(Quixote CONFIG REQUIRED COMPONENTS arrow_adapter)
target_link_libraries(application PRIVATE Quixote::arrow)
```

```cpp
#include <quixote/arrow.h>
#include <arrow/api.h>

auto input = quixote::FromArrow(arrow_batch);
auto query = session.FromTable(quixote::Table::FromBatches(input.schema(), {input}));
auto reader = quixote::ToArrow(query.Stream()); // official RecordBatchReader
```

`FromArrow` also accepts a shared RecordBatchReader and returns a one-shot
native BatchSource. `ToArrow(batch)` returns an official RecordBatch. The
adapter uses official Export/ImportRecordBatch and Export/ImportRecordBatchReader
functions. Supported payloads are borrowed. Round-trip and sliced-input tests
check buffer addresses and literal values. Returned Arrow batches retain their
owners after reader, Session, and Runtime close.

Direct Arrow status failures become engine exceptions, and Arrow OutOfMemory
becomes std::bad_alloc. Reader callback failures pass through the existing C
Stream errno boundary, with official Arrow readers returning Status. C Stream
errno cannot preserve every engine error distinction. No Status type enters the
core.

The current adapter target requires `Arrow::arrow_shared`. The application
supplies that SDK, because Quixote neither vendors nor bundles libarrow.
Core-only consumers can use an installation containing the adapter without
finding Arrow. Python wheels exclude it and are tested separately from this SDK,
since PyArrow supplies its own Arrow libraries.
