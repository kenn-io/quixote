# Vortex reads and writes

The optional Vortex component reads and writes local
[Vortex](https://github.com/vortex-data/vortex) files through the same query API
as Parquet. It wraps Vortex's own Rust library through its C interface; Quixote
does not reimplement the format. The [design](design/vortex.md) explains the
approach and the research it supports. Build setup and the pinned release are in
[development](development.md#optional-vortex-scan-and-writer). The component is
not in the default wheel.

```python
query = session.scan_vortex("data.vortex", columns=["x", "y"])
query.filter(qe.col("x") < 512).sink_vortex("out.vortex")
```

C++ uses `ScanVortex`, `WriteVortex`, `EnableVortexSql` and `RegisterVortex` from
`<quixote/vortex.h>` and links `Quixote::vortex`. SQL sessions with Vortex enabled
accept `read_vortex('path' | ['a', 'b'] | 'directory')` and
`COPY ... TO 'path' (FORMAT VORTEX)`. Python sessions enable both automatically.
`session.register(name, path)` and SQL `tables=` mappings choose Vortex when every
path is a `.vortex` file or a directory holding `.vortex` files and no `.parquet`
files. ADBC connections do not support Vortex.

## Contracts

- Column selection, order and missing/duplicate-name errors follow `ScanParquet`.
  A multi-file scan requires the same type for each selected column in every
  file; selecting all columns also requires every file to have the same column
  set. An empty column list counts rows from metadata without reading data.
- Output keeps file order, and files are read in the given order. Directories
  expand to their `.vortex` files sorted by name.
- Files must stay unchanged while a scan or a query derived from it exists.
  Queries share one Vortex session. When a path names a different file than
  before (device, inode, size, modification or change time), later plans use a
  fresh session, so a scan planned after an overwrite sees the new file.
- Paths are taken literally: they are resolved through the filesystem (so `..`
  after a symlink follows the link) before Vortex sees them, and a resolved path
  containing `*?[]{}`, including in the working directory, is rejected because
  Vortex would read it as a glob pattern.
- Every supported column type round-trips except the large forms: `LargeUtf8`,
  `LargeBinary` and `LargeList` read back as `Utf8`, `Binary` and `List`. Vortex
  does not distinguish them. Types the engine lacks, such as fixed-size lists,
  fail at planning and name the column; other columns of the file stay readable.
- The writer refuses nested columns (struct, list, map) that contain string or
  binary values. Vortex returns those values as Arrow views, which Quixote's
  Arrow import converts only at the top level. Numeric nested columns work.
- Writes go to a temporary file that replaces the target only after Vortex
  writes its footer. Without `overwrite`, an existing target fails and is left
  untouched. Failure or cancellation leaves no output. `COPY` rejects a
  compression option; Vortex chooses its own encodings.

## How the scan runs

Each file is split into row ranges of 65,536 rows. Scan contexts claim ranges in
order, and each range is one Vortex scan with the selected columns. The scan
context calls Vortex itself, so Vortex decodes on Quixote's CPU threads and uses
as many of them as the query does. Vortex reads the file on its own threads while
the context waits. Each Arrow batch it returns counts against the query's memory
budget while the context holds it. Quixote evaluates filters on Vortex's
buffers in place, and only the rows that pass are copied, into dense columns in
the budget, as in a Parquet scan; without a filter every row is copied.

Vortex evaluates a scan's filter itself when every predicate has an exact Vortex
form and the scan reads a string or binary column. Vortex then compares values
while they are still encoded, for example a string against a dictionary once
per distinct value, and exports only the passing rows. The forms are
comparisons of integer, date and decimal columns with literals or with a column
of the same type, equality and `IN` on strings, `BETWEEN`, null tests, and
`AND`, `OR` and `NOT` of these. Literals must convert to the column's type
without rounding. Floats, string ordering, `LIKE` and computed expressions stay
in Quixote. A context that pushes reads four consecutive ranges of a file as one
Vortex scan, since every Vortex scan in the process shares one executor and
waits there. The scan stops pushing once more than half the rows of its first
four pushed scans pass, since filtering inside Vortex then saves little. A scan
that must report source row positions does not push. Vortex 0.93 exports every
decimal of up to 38 digits as 16-byte `Decimal128`. A decimal of at most 18
digits is kept in eight bytes, as a Parquet scan does, so comparisons,
arithmetic and sums on it take the narrow paths.

## Known gaps

- Vortex 0.93 never fully frees a session that has run a scan (about 90 KB).
  The shared session avoids this per query; each file replacement that forces a
  new session still retains one. Not yet reported upstream.
- Memory Vortex allocates internally (decode scratch, read-ahead) is not charged
  to the query budget. Only the copied batches are. Converting string views and
  dictionaries also allocates before that copy; it is capped at the budget's
  remaining bytes but not charged. A pushed filter's columns are decoded inside
  Vortex, one range at a time per context, and are not charged either.
- Nested columns with string or binary values (see Contracts).
- Profiles label Vortex scans and writes as `ParquetScan` and `ParquetWrite`.
- Vortex performs its own file reads, so they bypass Quixote's I/O scheduling.
  A CPU thread waits while Vortex reads, so cold storage can leave it idle.
- Scans that read only fixed-width columns keep their filters in Quixote.
  Pushing them made TPC-H Q6 1.6 times faster on eight threads, but made Q3
  21% and Q7 13% slower on 32 threads, where about a third to a half of the
  rows pass and feed a join. They need a better rule before they are pushed.
- No statistics pruning beyond what Vortex does for a pushed filter.
- The Vortex code is not covered by the sanitizer builds; only the C++ wrapper is.
