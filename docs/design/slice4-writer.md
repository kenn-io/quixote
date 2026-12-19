---
type: Explanation
title: "Bounded Parquet query sink"
description: "Describe the bounded Parquet query sink and its serial writer checkpoint."
generated: { by: codex/gpt-6.1-terra, at: "2026-12-19T08:30:48Z" }
---

# Bounded Parquet query sink

The initial serial writer described here is the preserved #fax2 checkpoint.
[Parallel preparation](parallel-writer.md) supersedes its context and chunk
layout; the public contracts are maintained in [Parquet](../parquet.md).

Execute inline under #fax2 and `engine.md`; use the existing runtime, exception,
PMR, C++20 and uv contracts. This plan records implementation decisions within
the already authorized numeric writer. No new executor or asynchronous-I/O library.

## Contract and architecture

Native entry point in `quixote/parquet.h`:
`void WriteParquet(const Query&, const std::string&, ParquetWriteOptions = {}, ExecutionOptions = {})`.
Python: `query.sink_parquet(path, *, compression="zstd", row_group_rows=131072,
page_rows=8192, overwrite=False, memory_limit=None, max_contexts=None)` returns None.
Write flat required/nullable int64, PLAIN values, V2 pages, ZSTD level 1 or explicit
uncompressed output. Reject other types before starting execution. Names and
nullability survive; Arrow field/schema metadata is not encoded in the first writer.
Empty input produces a valid schema/footer with zero row groups. No dictionary,
statistics, encryption, nested types or cloud sink in this increment.

Use two private sink contexts beside the existing producer contexts: CPU prepares
pages and I/O drains column chunks. They share the same QueryState, CPU/I/O pools,
working budget, admission and cancellation. `max_contexts` limits producers; the
two sink state machines add contexts, not threads. A private StartSink completion
handle supports timed waiting and cancellation for Python signal polling.
The core has no dependency on Parquet, codecs or Python.

The pipeline's one output slot transfers batches to the sink without exporting
their bytes into held results. Gather immutable batch slices up to one row group;
prepare one page per CPU invocation. Queue at most one prepared column chunk
beside one in-flight write and one chunk being prepared. This overlaps encoding
and writes while bounding payload storage. Release each row group's inputs when
all columns are prepared. Preserve source order for projection output; grouped
output keeps its existing unspecified order.

Use PMR for input descriptors, page/chunk buffers and row-group summaries. Encode
footer records through the existing vendored Thrift compact protocol into a PMR
transport, without building an unbounded generated FileMetaData object tree.
Budget metadata grows with row-group/column count and fails if it exhausts Q.
Tiny protocol-internal bookkeeping remains an explicitly external allocation.
Use Zstandard custom allocation callbacks for the reusable compression context;
callbacks catch exceptions and return null, then rethrow the captured exception
at the batch boundary. Disable codec worker threads and dictionary training.
Keep the old decoder-only Zstd prefix frozen; build compression+decompression
at the same 1.5.7 pin and -O2 flags in a new local prefix.

Ruling: write to an exclusively created sibling temporary file, close it after
the footer/trailer, then publish atomically. Default publication refuses an
existing destination; explicit overwrite uses rename. Failure/cancellation before
publication removes the temporary file and preserves an existing destination.
Publication is the commit point: cancellation racing after it may report
Cancelled with a complete destination already present. Never leave a partial
destination. Success includes all accepted I/O, footer, close and publication;
it does not promise fsync durability. Normal opening, writes, close and publication
run on the I/O executor. Failure cleanup is RAII after accepted work drains and
may run on the draining thread.

Alternative pull-loop writing would run encoding/I/O on the caller and move
output outside the working budget. It does not meet the coordinated-execution
contract. A full Arrow writer port would retain its encoding/property facade;
the selected PLAIN/V2 writer uses existing private metadata types/protocol and
the format's simple numeric encoding instead. Record inspected clean-pin writer
fragments before implementing encoding.

## Tasks and checks

- [x] `src/sink.h`, `src/query.{h,cc}`: private QuerySink prepare/write contexts
  and SinkExecution with WaitFor/Finish/Close. Add native sink tests first:
  actual filter/project/group output, one CPU+one I/O worker, slow write while
  short work progresses, no held-result charge, first I/O failure, cancellation
  and released reservations. Run plain and TBB CTest targets.
- [x] `src/parquet/write_file.{h,cc}`: private file boundary with Write, Finish,
  Cancel and RAII cleanup. Test byte publication, existing destination,
  overwrite, empty/error paths and cancellation before publication. Use a
  controlled private file implementation for slow/failed-write integration tests.
- [x] `src/parquet/write.{h,cc}` and `write_metadata.{h,cc}`: supported schema,
  options, bounded row groups/pages, nullable levels, PLAIN values, ZSTD and
  compact footer. Test external Arrow reading before exposing the Python sink.
  Include sliced/unaligned input, cross-batch groups/pages, all-null pages,
  empty/grouped output and real PMR failure during encoding/footer construction.
- [x] Add native/public and Python entry points; signal polling cancels/drains
  with the GIL released. PyArrow and DuckDB cross-read exact output. Cover
  Ctrl-C, source errors, slow sinks, write/close failures, retained inputs and
  cancellation. Installed consumers and wheels use the standalone link closure.
- [x] Measure writer wall/CPU, file size and working memory separately from
  reads against matched Arrow/Parquet settings. Run native, sanitizer and full
  installation qualification; preserve exact source/dependencies/binaries/logs.
  Update the development status; other goal gates stay open.

Review focus: incomplete row groups at EOF, source/sink backpressure on one
worker, cancellation during accepted writes, destination races at publication,
and allocation failure with temporary files alive. Each has a behavioral test
above; no filesystem operation should rely on a successful encode to clean up.
