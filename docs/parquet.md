---
type: Reference
title: "Parquet reads and writes"
description: "Describe the optional Parquet reader and writer and their query interfaces."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-22T18:10:00Z" }
---

# Parquet reads and writes

The optional component turns a local Parquet file into the normal query API:

```python
query = session.scan_parquet("data.parquet")
result = query.filter(qe.col("x") < 512).select(
    (qe.col("x") + qe.col("y")).alias("value")).collect(max_contexts=4)
```

C++ uses `quixote::ScanParquet(session, path)` from `<quixote/parquet.h>` and
links `Quixote::parquet`. File planning, storage reads and column cursors are
private, with no compatibility promise to Arrow's Parquet reader API. A list of
`ParquetFile` can mix paths with files in memory. The CPU workers read the pages of
such a file themselves. Its page index is read on an I/O thread, as for other
files. Because the file never changes, the scan does not compare versions of it.

The application can also read a file itself (`RandomAccessFile`). Such a read can take
any time, so it runs neither on a CPU worker nor on an I/O thread, but on a waiting
thread, like the calls of a table source (`StartStorageRead`). It reads what the I/O
thread would read for a local file, and then the CPU workers decode it. Until it
returns, its thread owns the context of the scan. The runtime calls that context again
all the same, so that it can hand on finished rows. `State::Next` therefore looks at
`host_reads_` before anything else. A read can also outlast its stage, for example a
branch of a `UNION ALL` that a `LIMIT` ends. So it holds the stage (`ScanOwner`).
A stage cancels the token of its reads when its own `LIMIT` has enough rows, when a later
stage stops it and when the query ends. What the application throws after that counts
for nothing. A context that waits for the application holds no thread. With one context for each CPU
thread, a slow store would mostly have nothing to do. So a query that reads such files gets
up to 32 contexts (`QueryContexts`), but no more than there are row groups to read
(`HostReads`), and 32 MiB of its limit for each. A query keeps its usual number if a `LIMIT`
can stop any part of it early. With more than 8 queries in a runtime, each gets fewer, because
every read that waits keeps a thread waiting.

Those beyond the usual number are only there to wait, and they rest (`HasToRest`) while
waiting gains nothing. All files of a table share a `RequestTimes`, the mean of how long
about 16 requests waited, without what their threads computed. The footers already count.
From 1 ms on, the others take part. If the requests get fast, each finishes its row group
and rests again. They only read and decode for a top 10: each context finds best rows of its
own first, so `ParallelTopKState` has no more than the usual number. A caller that takes the
rows of a stream as they come may not want all of them. So a scan that it can stop early
(`OutputState::kCaller`) begins with the usual number, and the number doubles with each
batch that the caller takes after the first (`WantMore`). Some queries would have a single
context if no context were there only to wait. Such a scan begins with one part of its files,
and with more only when the caller asks for rows that are not there (`MayBeginPart`). From then
on nothing holds it back, so the caller cannot wait for a context that rests. A scan behind a
sort, a grouping or a window such as `count(*) OVER ()`, or on the build side of a join, has to
be read in full for the first row, and does not begin small. A context that rests looks again
after each wake of the query. It has to be woken when the last row group is taken, because a
scan ends when all its contexts have.

A footer is read while a query is planned, on the thread that plans it and on waiting
threads beside it. A scan that is planned without SQL is an `ActiveStatement` for this, or
`Session::Cancel()` would not find it.

An object store takes about 50 ms to begin with an answer. So the last 64 KiB of a file come
in one request, which has the footer of most files. Its first four bytes are not looked at.
For pages, a context collects what its waiting columns still need in the row group
(`ReadHostPages`): the rest of their chunks, or the pages that the page index has left. Late
columns wait for the filter as in a local file, but come along if they are small and near.
`PlanRequests` joins ranges with up to 1 MiB between them, but never reads more for nothing
than what is wanted (64 KiB are always allowed). A context can have several requests open. `HostFile` keeps the answers in windows, and the CPU workers take pages from
there as they take those of a local file from the page cache (`ReadAvailable`). A window goes
when all that the scan can still need has been taken from it, or at the end of the row group.
Windows are spare memory (`BudgetState::AddSpare`): before an allocation of the query fails,
the query takes them all back and tries again. The scan then asks the application once more for what it lost. Only a
request that still runs cannot give its memory back, because the application writes there. It
got at most a quarter of what was free. So with several contexts, a query that needs nearly
all of its limit can still fail where a scan page by page would not. A context only waits for
requests that have some bytes of the pages it waits for. What comes later in the row group
would hold back its rows. The page index is skipped if all columns of the row group together
cost less than its request, and if the query has memory for a full window beside them.

`ParquetFile::hidden` names rows that no query may see. A slice that has such rows
starts its filter from a mask without them, and does not expand their text from a
dictionary, neither in a flat column nor inside a struct, list or map. A test of a whole
dictionary can include values that only they use. It leaves a value that fails to the
rows, as it does without hidden rows.
A row group or a long run of hidden rows is skipped without decoding. In a profile,
`rows_in`, `rows_out`, the rows of join filters and the rows of a span leave
hidden rows out. The number of row groups and pages describes the file as it is.

`ParquetScanOptions::columns` gives a scan the columns of a table. `TableColumns` finds
them in each footer by field ID or by name (`FindColumns`). `ParquetFile::field_ids`
gives the fields of a file their IDs by name first (`IdsByName`). Everything that a file
has stays with its partition: its names, encodings and whether a column can hold nulls.
Only the schema of the scan is that of the table. A column that a file does not have is
a `ConstantColumn`: a small chunk in memory with one dictionary entry and one run for
each page, and with the statistics of its value. The rest of the scan does not know the
difference, except that a profile does not count these pages. If a file has narrower
numbers than the table, `ValueEncoding::stored` is their width. The reader then widens
each page or dictionary after it is decoded, and `FooterColumns` and the page index
widen the bounds. What comes after them only sees numbers of the table's type. Such a
scan does not use the Arrow schema in a footer, because the table says how wide the
offsets of a text are.

Select a subset at scan construction when the file has other flat types:

```python
query = session.scan_parquet("lineitem.parquet", columns=["l_shipdate", "l_orderkey"])
```

C++ passes `std::vector<std::string>{"l_shipdate", "l_orderkey"}` as the third
argument to `ScanParquet`. The selected names define the input schema and its
order. Omitted/`None` selects all fields; an empty list selects zero fields while
preserving rows, so `scan_parquet(path, columns=[]).select(qe.count_rows())`
can count rows without reading values. Missing or duplicate names fail during
planning. Referenced columns must be included in the scan's column list.

Supported selected types: flat required/optional signed int32/int64, float64, UTF-8, Date32 and decimal128, PLAIN/dictionary encoding
including transitions, integer DELTA_BINARY_PACKED, data pages V1/V2,
uncompressed and compressed pages (Zstd, Snappy, LZ4_RAW, Gzip and Brotli; the
writer offers all but Brotli). Delta encoding is supported for INT32/INT64 storage,
including Date32 and integer-backed decimals. It uses bounded page views and can
skip unselected values without materializing a decoded page. Values unpack
eight at a time, with AVX2 or NEON where the CPU has it, and a second pass over the
output adds the deltas. A selective read decodes blocks of 1,024 values and
takes the selected ones, because a value depends on every delta before it.
Block geometry, used widths, varints, padded body lengths and value/null counts
are validated.
Signed differences and reconstruction follow the format's modular arithmetic.
The format limits INT32 deltas to 32 bits. DuckDB 2.0 subtracts them in 64 bits
and can write a 33rd bit, so the reader accepts one and reconstructs modulo 2^32.

A DELTA_LENGTH_BYTE_ARRAY page stores all its string lengths and then all the
bytes. Loading the page finds where the bytes start from the miniblock headers.
Each batch then decodes its own lengths and copies its bytes once, because they
are adjacent. String filters run on the page and copy only the survivors, as for
PLAIN pages. A batch does not borrow its bytes: DuckDB writes one page for each
row group, and a few rows would keep tens of megabytes in memory. DELTA_BYTE_ARRAY
values share prefixes, so that encoding still rebuilds the whole page first.

Text must be valid UTF-8, checked with AVX2 or NEON where the CPU has it, by the
algorithm of Keiser and Lemire that the simdutf library also uses. A
string dictionary is checked once, when its page is decoded. An invalid entry is an
error even if no row uses it, as in DuckDB. From pages of any other encoding,
`ColumnReader::CheckText` checks the strings that leave the reader: those of a
plain read, of a selection, and the survivors of a string filter. That covers
results, keys, expressions, late reads and nested leaves, because all of them take
their text from there. String filters and `octet_length` that work on the page
itself do not check it. A new path that returns text has to call `CheckText`.

Nested
schemas remain unsupported. Other flat types may be omitted, including strings
and booleans; requesting them fails. External column files, encryption,
unsupported codecs/encodings and invalid ranges fail when their columns are
opened. Omitted columns' data is not read. Files must remain
unchanged while a scan or derived query exists. Queries are repeatable against
the open file.

Planning parses the footer with the private generated Thrift types and retains
only the selected typed schema/ranges and row-group counts. It checks all schema/column
paths and physical types, required schema attributes and row counts. Signed int64
logical/converted annotations and metadata versions 1 and 2 are supported.
Date32 uses INT32 with a legacy DATE annotation, a logical DATE annotation, or
both consistently. Untagged INT32 and contradictory annotations are rejected.
Decimals use INT32, INT64 or FIXED_LEN_BYTE_ARRAY widths 1–16, with validated
precision/scale and consistent DECIMAL annotations. Variable BYTE_ARRAY decimals
remain unsupported. Integer decimal scans retain four/eight-byte storage; fixed
values decode signed big-endian bytes into four/eight/sixteen-byte storage.
Projection expands private narrow decimal values to Arrow decimal128 before
publication. A private scan-to-writer path can instead retain sealed narrow
storage through direct-column projections, including filtered gathers, when
precision is at most 18. This does not change public collection or streaming.
See [decimal execution](design/decimals.md) for arithmetic semantics.
The temporary generated metadata object, statistics and key/value metadata are
discarded. Execution binds separate predicate and output
column lists, remaps them once, and reads pages from their union. A count
without column references uses metadata row counts.

`MIN`, `MAX` and `COUNT` of plain columns, without groups, are answered from the
statistics of each row group that has good ones (`State::HasSummary`). The other row
groups are read, and both can occur in one query. With a filter, the statistics also have to
prove that all rows of the row group pass it. So a range over a table in the order of that
column reads the row groups at its two ends. A bound is good if it is a value of the column.
Parquet also allows bounds outside the data:

- The marks `is_min_value_exact` and `is_max_value_exact` say that it is one. Quixote, DuckDB
  and PyArrow 26 write them. Text, binary values, unsigned integers and decimals in byte
  arrays need them.
- Signed integers, dates, timestamps and decimals stored as integers also count without the
  marks if the old fields `min` and `max` name the same values, or are the only ones. Those
  are the extremes by definition. Older writers fill in both.
- A row group with hidden rows never counts, because its statistics include these rows.
- `FLOAT` and `DOUBLE` never count: statistics leave out NaN, which is the greatest value in
  Quixote, and may name either zero. `BOOLEAN` is read, too.

Nobody looks at the pages then. Damage to them, which reading the column would report as an
error, stays unnoticed by such a query. A file that has changed since planning is still an error.

Each context owns one row
group and exclusive cursors. Positional reads use the fixed I/O pool; one CPU
invocation processes page slices and their kernels until it reaches 32K source
rows, waits for I/O, or fills its output slot. Slices retain page boundaries;
each is also capped by the remaining invocation budget. A
compressed page can require decompression of more rows than the emitted batch.
The private flat-column cursor uses page framing, level and dictionary decoders;
it does not use Arrow's general ColumnReader or RecordBatch/builder path.
There is no nested pool.

Each selected column has a bounded range cursor. It initially reads 16 KiB for
headers, then fetches the current page body plus up to 16 KiB of lookahead.
The next read copies any unconsumed prefix into a new allocation before filling
its remainder on the I/O pool. Every allocation is charged before reading; a
single large page can still exceed Q. CPU work parses each header once, validates
column bounds, and decompresses the body. It uses pinned generated Thrift types,
with unused statistics strings skipped without allocating their contents. Page
headers are capped at 16 MiB. Rejected page-window experiments (smaller
lookahead, aggregate wake suppression, next-page prefetch, and a 256 KiB minimum
window) did not improve mixed-workload throughput and were not retained.

Required uncompressed PLAIN values become immutable buffer views. Slices stop
at the earliest current page boundary across all selected columns. Page sizes
need not match across columns. Output-only columns decode values after selection;
all selected page bodies are fetched and decompressed before that selection.
Compressed, nullable and dictionary values materialize into owned output buffers.
Ordered output advances by original source row ranges, including ranges whose
filter selects no rows. The cursor no longer uses libparquet's PageReader.

Integer/date value loops select their 64/32-bit word width before processing
rows. Date buffers retain four-byte storage through decoding, selected hydration,
projection and Arrow interchange.

Each context can hold one pending output morsel, plus the shared consumer slot.
Output drains in file order, including empty filtered morsels. A context handling
a large early group can reuse its slot while later groups wait. Reductions merge
context-owned partials without imposing output order.

Encoded input windows, decoded buffers and context descriptors share Q.
Footer bytes contribute their
serialized size to logical metadata accounting. Thrift/decoder object overhead,
codec-internal allocations and standard-library plan storage are not precisely
accounted. Delivered output owns its buffers independently of cursors.
Cancellation drains accepted reads before cleanup; blocking filesystem reads
cannot be interrupted by this implementation.

A borrowed slice retains and charges its entire sealed input allocation once,
including header lookahead. Delivering it transfers that allocation from Q to H
even if the cursor still reads it. Small compressed pages can share a window;
large pages retain their page plus lookahead. Report those physical allocations,
not just logical value bytes, when comparing memory.

Predicate-first hydration prepares filter columns, evaluates predicates, then
prepares surviving rows from output-only columns. Filter-only columns are dropped.
PLAIN payload values use direct addressing; optional fields decode definition
levels to map logical rows to packed values. Dictionary fields decode and validate
indices, fetching dictionary values only for survivors. Empty selections advance
all cursors and validate consumed bytes/indices without copying payload values.
Page decompression still occurs even if no row survives, except in one case. When
a dictionary is loaded, the filters on its column alone are tested on the entries
until one passes. If none does, the data pages that use the dictionary are skipped
after their headers, and the other filter columns skip the same rows. PLAIN and
delta pages of the chunk are still filtered by row. A filter that accepts null or
fails for an entry skips nothing, nor does one that follows a filter that can fail.
Comparisons with literals are always tested. Other expressions and IN lists with
more than eight values are tested only if there is at most one entry for 16 rows.
Damage inside a skipped page is not reported.

If a query reads a string column only for its byte length, the scan returns the
lengths as Int64 values and copies no text. PLAIN pages store each length before
its value, DELTA_LENGTH_BYTE_ARRAY pages store the lengths together, and a
dictionary keeps one length for each entry. A filter on the same column still
reads the text. DELTA_BYTE_ARRAY pages rebuild their strings first.

If all output-only columns can borrow the current required-PLAIN slice, output
retains those views and the kernels use the selection directly. Otherwise output
columns are compacted together, including any filter columns needed by outputs.
All-selected slices reuse decoded filter columns and use ordinary dense reads
for other columns. These rules avoid copying already borrowable values just to
compact them; there is no selectivity threshold or new public option.

The two CPU phases exchange context-owned column spans, not owning batches or
per-slice schema copies. Those descriptor views last until the next slice on that
context; projected batches independently own their immutable buffers. Selection
and decoding scratch are budgeted per context. Both phases complete within the
same CPU invocation; bounded range I/O precedes them. Suspending hydration for
deferred output-only payload I/O remains future work. Bounded buffering alone
does not reduce the selected column bytes read.

The local DuckDB reference implements this division in `EvaluateFilters` and
`DecodeRemainingColumns` (`extension/parquet/parquet_reader.cpp` at pin
`87ef6e10b6f7b1325e9c66154feb54b06c2445ba`), with selection-aware PLAIN decoding in
`ColumnReader::DirectSelect`. Arrow's current within-page `Skip` decodes discarded
values into scratch, so calling it is not sufficient for this goal.

The reader's implementation and installed CMake component no longer depend on
libarrow/libparquet. The private hybrid RLE decoder consumes definition levels
and dictionary indices across arbitrary batch boundaries, with bounded loads
and batch validation of dictionary references even for discarded rows. PLAIN
dictionary pages remain immutable budgeted leases; their data pointer is resolved
once per batch. The unpacker uses fixed-width word blocks and, on x86-64, SSE2
widening for byte-aligned indices. Apple qualification remains separate.

Zstandard 1.5.7 is linked statically. The reader's temporary codec
workspace remains outside the budget ledger; page outputs stay budgeted.

Brotli 1.2.1 is linked statically for reading. Its window, prefix-code tables
and decoder state all come from the query's budget and are freed at the end of
each page. A page must decode to exactly the size in its header and use all of its
compressed bytes. The scan checks for cancellation about every 128 KiB of input or
output, although the decoder can first fill a window of up to 16 MiB.

The minimal Thrift compact-protocol and memory-transport sources are compiled into
Quixote's Parquet archive, with private namespaces and no external Thrift or
Boost dependency. Tests and reference benchmarks still use the official SDK.
See [build instructions](development.md) for the static codec package and
standalone native/Python builds. Correctness and packaging checks do not
establish a throughput improvement.

## Bounded query output

`query.write_parquet(path, *, compression="zstd", row_group_rows=131072,
page_rows=8192, overwrite=False, memory_limit=None, max_contexts=None)` executes
the query and returns None after footer, close and publication complete. Native
callers use `WriteParquet(query, path, ParquetWriteOptions, ExecutionOptions)`, or
pass an `OutputFile` of their own instead of the path.
Both entry points use the same scheduled sink. `max_contexts` limits producers
and, independently, column preparation. Preparation is also capped by the number
of columns and runtime CPU capacity; `max_contexts=1` is a serial encoding control.

The writer supports flat required/nullable int32/int64, float64, UTF-8, Date32, times, timestamps and decimal128. It uses PLAIN, adaptive dictionary or delta encoding on V2 data pages, Zstandard level
1 and explicit `compression="uncompressed"`. Row-group and page row counts must
be positive, with page_rows no larger than row_group_rows. Schema names and
nullability survive; Date32 output uses INT32 with DATE annotations. Decimal
output uses INT32 at precision 1–9, INT64 at 10–18, and 16-byte big-endian
FIXED_LEN_BYTE_ARRAY at 19–38, with both DECIMAL annotations
and preserves precision/scale. Arrow
field/schema metadata is omitted. Empty input produces
a schema/footer with zero row groups. Encryption and remote output are outside
this writer's scope. The footer has a null count for every column chunk and, if
the chunk holds a value other than NaN, bounds in `min_value` and `max_value`.
The [user guide](user/parquet.md) says which bounds are cut or left out.

Preparation contexts encode separate columns of one row group in parallel,
one page per invocation. Each owns its reusable page buffers and compression
context. One additional context submits writes in column order to the runtime's
existing I/O pool. These contexts add no threads. A slow write permits other CPU
work to proceed. The sink retains one row group of input slices, at most one
carry batch, P working or ready column chunks for P preparation contexts, and one
in-flight chunk. The last column handoff releases that group's input slices;
the next group can start while its write runs. Page buffers, chunk storage,
row-group summaries and compression contexts share the query budget. Increasing
preparation concurrency can require a larger budget. Footer summaries grow with the number
of row groups; exhausting Q raises ResourceLimitError. The sink consumes batches
without moving their bytes into caller-held results. The writer's Zstd
compression context uses custom PMR allocation callbacks that catch exceptions
and rethrow at the batch boundary, without codec worker threads or Zstd
dictionary training. Never call `QueryState::Wake` while holding the output or
coordinator mutexes. A rejected 32K-row multi-page preparation variant did not
improve compressed throughput and worsened scheduled short-query latency.

Output uses an exclusive sibling temporary file. Successful close precedes atomic
publication. The default refuses to replace an existing destination; overwrite=True
replaces it only with a complete file. Failure or cancellation before publication
removes temporary output after accepted I/O drains. Cancellation racing after
publication may report CancelledError with a complete destination already present.
This is a completion guarantee, not an fsync durability guarantee. Local filesystem
writes cannot be interrupted while in progress. Python polls signals as collect()
does and preserves producer exceptions through cancellation/drain.

A scan can write an atomic replacement of its own input path with overwrite=True;
its open input descriptor continues reading the original file. External mutation
of the input contents remains unsupported.
