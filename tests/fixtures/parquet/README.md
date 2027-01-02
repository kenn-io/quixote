# Offline Parquet reader corpus

`cases.txt` drives native and Python query tests. Thirteen valid files check ordered
values/nulls against literal CSV goldens, sparse filtering, collect, retained
stream output and cleanup. Two malformed files check Invalid/ValueError.
Stream failures also run through
the Arrow C Stream consumer. Native corpus binaries link no Arrow/Parquet SDK.

Generated numeric data have 4,097 rows, three row groups, `x=0..4096`, and
`y=null` every seventh row, otherwise `i%11-5`. Arrow 26.0.0 writes V1 dictionary
fallback, V2 ZSTD, and both page versions with Brotli and dictionary fallback.
DuckDB 1.4.4 writes V1 PLAIN/dictionary with both codecs;
Polars 2.0.0 uses its native Rust writer with both codecs. The additional DuckDB
V2 delta fixture contains one column with 100 rows (`x=0..99`). The four-row
Arrow fixture has a plain predicate column without statistics and two
dictionary-encoded aggregate inputs. All three columns are required Int64.
These versions identify the tools used to generate the fixtures.

Five files are not in `cases.txt`. Only the test of hidden rows reads the first three.
`arrow-uneven-pages` has 9,000 rows in one row group, in which the pages of the
three columns end at different rows. Quixote's own writer ends them at the same
rows. `arrow-long-dictionary-text` has 32,768 rows. Their text is one letter in the
first row and the same 70,000 letters in all others, so it does not fit in a column.
`arrow-split-lists` has 400 rows with lists of texts, and V1 pages that also end within a
list. Quixote's own writer ends them between rows.
The fourth, `arrow-narrow-numbers`, is for the test of tables with wider types than
their files. Its 3,000 rows have INT32 and FLOAT columns in each encoding, with V1 pages
and a page index.
The last one, `arrow-11-v2-pages`, has 60 rows and is written by Arrow 11.0.0. Its V2 pages
have the number of items where that of the rows belongs, can begin inside of a row, and
say that there is no NULL. `arrow_11.py` writes it, with `uv run`.

The Apache corpus is pinned to
[`56653c437c8092f704a092d0d1d4e600124cd49f`](https://github.com/apache/parquet-testing/tree/56653c437c8092f704a092d0d1d4e600124cd49f).
Its archive SHA-256 is
`50be9e0d460c85cd1ddd59d58f4ad51fe25273f022d1802f1dc9ee3f39c3fd7d`.
`extract_column.cc` keeps the entire original page region byte-for-byte and
reduces only footer schema/column lists. It does not decode or re-encode pages.
The resulting files retain some unused column bytes to make this guarantee
simple to audit. `provenance.json` records original/output and unchanged-prefix
hashes. Both PyArrow and DuckDB verify the goldens during generation.

| Fixture | Original | Coverage |
| --- | --- | --- |
| java-tiny-dictionary | data/alltypes_tiny_pages.parquet, bigint_col | parquet-mr 1.12 snapshot; 528 dictionary-encoded data pages |
| java-tiny-plain | data/alltypes_tiny_pages_plain.parquet, bigint_col | same writer; 528 PLAIN pages |
| java-required | data/nonnullable.impala.parquet, ID | parquet-mr 1.8; required int64 |
| invalid-dictionary-width | bad_data/ARROW-GH-41321.parquet, int64 | Original malformed dictionary index width; rejected during decoding |
| invalid-physical-type | bad_data/PARQUET-1481.parquet, unchanged | Corrupt physical type; rejected during planning |

Other bad-data files at this pin do not contain applicable flat-int64 corruption:
ARROW-GH-41317's flat integer columns decode successfully; ARROW-GH-45185 and
ARROW-RS-GH-6229-LEVELS concern repeated/nested data; ARROW-GH-47662 is fixed-length
binary; the 14 variant fixtures use binary variant structures. ARROW-GH-43605
has an unsigned int16 annotation on INT32; its zero-width dictionary index case
is covered by the private decoder's width-zero tests. ARROW-RS-GH-6229-DICTHEADER
uses INT32/binary columns; its negative dictionary count is transposed to an
int64 page in `MalformedFlatPages`. Unsupported schemas are not counted as
successful malformed-page decoding tests. Checksums are not qualified here.

To regenerate, unpack the pinned archive into an ignored build directory, build
the extractor against an existing Parquet-enabled Quixote build, then use uv:

```sh
c++ -std=c++20 -O2 -Isrc tests/fixtures/parquet/extract_column.cc \
  build/performance/libquixote_parquet.a build/performance/libquixote_core.a \
  build/performance/libquixote_thread_pool.a build/performance/libquixote_zstd.a \
  build/performance/libquixote_brotli.a \
  -pthread -o build/parquet-corpus/extract_column
uv run tests/fixtures/parquet/generate.py \
  --corpus build/parquet-corpus/parquet-testing-56653c437c8092f704a092d0d1d4e600124cd49f \
  --extractor build/parquet-corpus/extract_column
```

The Apache-derived fixtures retain the license in `LICENSE-parquet-testing.txt`.
All generated numeric values are synthetic.
