# /// script
# requires-python = ">=3.14"
# dependencies = ["duckdb==1.4.4", "pyarrow==26.0.0", "polars==2.0.0"]
# ///
"""Regenerate offline fixtures; see README.md for the pinned corpus/tool build."""
import argparse
import csv
import hashlib
import itertools
import json
from pathlib import Path
import shutil
import struct
import subprocess
import sys

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "python"))
import parquet_footer  # noqa: E402

parser = argparse.ArgumentParser()
parser.add_argument("--corpus", type=Path, required=True)
parser.add_argument("--extractor", type=Path, required=True)
args = parser.parse_args()
out = Path(__file__).resolve().parent
records = []
cases = []


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def record(name, outcome="values", expected=None, source=None):
    path = out / (name + ".parquet")
    entry = {"name": name, "outcome": outcome, "sha256": sha(path)}
    if source:
        entry.update(source=str(source.relative_to(args.corpus)), source_sha256=sha(source))
        # Extraction changes only the footer, leaving every original page intact.
        raw = source.read_bytes()
        end = len(raw) - 8 - int.from_bytes(raw[-8:-4], "little")
        if name != "invalid-physical-type":
            assert path.read_bytes()[:end] == raw[:end]
            entry["unchanged_prefix_bytes"] = end
            entry["unchanged_prefix_sha256"] = hashlib.sha256(raw[:end]).hexdigest()
    if outcome == "values":
        actual = pq.read_table(path).to_pydict()
        if expected is None:
            expected = actual
        assert actual == expected
        # An independent reader validates both writer output and golden values.
        with duckdb.connect(":memory:") as db:
            rows = db.execute("SELECT * FROM read_parquet(?)", [str(path)]).fetchall()
        assert rows == list(zip(*expected.values()))
        with (out / (name + ".csv")).open("w", newline="") as file:
            writer = csv.writer(file, lineterminator="\n")
            writer.writerow(expected)
            writer.writerows(["null" if v is None else v for v in row] for row in rows)
        entry["writer"] = pq.read_metadata(path).created_by
    cases.append(f"{name} {outcome}\n")
    records.append(entry)


rows = 4097
expected = {"x": list(range(rows)), "y": [None if i % 7 == 0 else i % 11 - 5 for i in range(rows)]}
table = pa.table(expected)
for name, version, codec in (("arrow-v1-plain-fallback", "1.0", "NONE"), ("arrow-v2-zstd", "2.0", "zstd"),
                             ("arrow-v1-brotli", "1.0", "brotli"), ("arrow-v2-brotli", "2.0", "brotli")):
    pq.write_table(table, out / (name + ".parquet"), compression=codec,
                   data_page_version=version, row_group_size=2048, data_page_size=1024,
                   dictionary_pagesize_limit=128, write_batch_size=128)
    record(name, expected=expected)

# No page of one column ends where a page of another one does. Only for the native test of hidden rows.
uneven_rows = 9000
uneven = {"id": list(range(uneven_rows)), "k": [None if i % 11 == 0 else i * 7919 % 1000 for i in range(uneven_rows)],
          "s": [f"tag{i % 13}" for i in range(uneven_rows)]}
pq.write_table(pa.table(uneven), out / "arrow-uneven-pages.parquet", compression="zstd", data_page_size=2048,
               dictionary_pagesize_limit=2048, write_batch_size=100, use_dictionary=["k", "s"])

# One short text and many times the same long one, together more than 2 GiB. Also only for that test.
long_rows = 32768
long = pa.DictionaryArray.from_arrays(pa.array([0] + [1] * (long_rows - 1), pa.int32()), pa.array(["a", "x" * 70000]))
pq.write_table(pa.table({"id": range(long_rows), "y": long}), out / "arrow-long-dictionary-text.parquet", compression="zstd",
               use_dictionary=["y"], data_page_version="2.0", row_group_size=long_rows, write_batch_size=long_rows,
               max_rows_per_page=long_rows, data_page_size=1 << 20)

# Numbers of four bytes in every encoding, with V1 pages. Only for the native test of wider types, which computes them.
narrow_rows = 3000
spread = [i * 2654435761 % 2**32 for i in range(narrow_rows)]
some = [None if i % 7 == 0 else i for i in range(narrow_rows)]
narrow = {
    "id": pa.array(range(narrow_rows), pa.int64()),
    "plain": pa.array([None if i is None else spread[i] - 2**31 for i in some], pa.int32()),
    "delta": pa.array([None if i is None else spread[i] - 2**31 for i in some], pa.int32()),
    "split": pa.array([x - 2**31 for x in spread], pa.int32()),
    "coded": pa.array([(i % 5 - 2) * 10**9 for i in range(narrow_rows)], pa.int32()),
    "u": pa.array(spread, pa.uint32()),
    "f": pa.array([i / 8 for i in range(narrow_rows)], pa.float32()),
    "g": pa.array([None if i is None else -i / 8 for i in some], pa.float32()),
}
pq.write_table(pa.table(narrow), out / "arrow-narrow-numbers.parquet", compression="NONE", data_page_version="1.0",
               row_group_size=1500, data_page_size=1024, write_batch_size=100, use_dictionary=["coded"], write_page_index=True,
               column_encoding={"id": "PLAIN", "plain": "PLAIN", "delta": "DELTA_BINARY_PACKED", "split": "BYTE_STREAM_SPLIT",
                                "u": "PLAIN", "f": "BYTE_STREAM_SPLIT", "g": "PLAIN"})

# Lists of texts whose V1 pages end anywhere, also within a list, which no writer here does by itself. Only for the
# native test of hidden rows.
split_rows = 400
items = [None if i % 13 == 0 else [None if (i + n) % 5 == 0 else "" if (i + n) % 7 == 0 else f"t{i * n}" for n in range(i % 9)]
         for i in range(split_rows)]
events = []  # Whether it goes on with the list of the one before, its definition level and its text.
for row in items:
    events += [(int(n > 0), 2 + (text is not None), text) for n, text in enumerate(row)] if row else [(0, int(row is not None), None)]
texts = sorted({text for _, _, text in events if text is not None})


def text_bytes(values):
    return b"".join(struct.pack("<I", len(value)) + value.encode() for value in values)


def index_bytes(values):  # A run for each index of 16 bits.
    return b"\x10" + b"".join(b"\x02" + struct.pack("<H", texts.index(value)) for value in values)


def list_pages(encoding, encode):
    pages, start, sizes = [], 0, itertools.cycle([3, 5, 1, 8, 13])
    while start < len(events):
        part = events[start:start + next(sizes)]
        start += len(part)
        pages.append(parquet_footer.data_page([event[0] for event in part], [event[1] for event in part],
                                              encode([text for _, _, text in part if text is not None]), 1, 3, encoding=encoding))
    return pages


path = out / "arrow-split-lists.parquet"
pq.write_table(pa.table({"id": pa.array(range(split_rows), pa.int64()), "coded": items, "plain": items}), path)
parquet_footer.replace_pages(path, [
    [parquet_footer.data_page([0] * split_rows, [1] * split_rows, struct.pack(f"<{split_rows}q", *range(split_rows)), 0, 1)],
    [parquet_footer.dictionary_page(text_bytes(texts), len(texts)), *list_pages(8, index_bytes)], list_pages(0, text_bytes)])
assert pq.read_table(path).to_pydict() == {"id": list(range(split_rows)), "coded": items, "plain": items}

payloads = {"p": [3, 0, 2, 1], "a": [5, 7, 5, 7], "b": [11, 13, 11, 13]}
required = pa.schema([pa.field(key, pa.int64(), nullable=False) for key in payloads])
name = "arrow-required-dictionary-payload"
pq.write_table(pa.table(payloads, schema=required), out / (name + ".parquet"),
               use_dictionary=["a", "b"], write_statistics=["a", "b"], compression="NONE")
record(name, expected=payloads)

with duckdb.connect(":memory:") as db:
    for codec in ("UNCOMPRESSED", "ZSTD"):
        name = "duckdb-" + codec.lower()
        # V1 keeps the high-cardinality column PLAIN; V2 would use delta encoding.
        db.execute(f"""COPY (SELECT i::BIGINT AS x,
          CASE WHEN i % 7=0 THEN NULL ELSE (i%11-5)::BIGINT END AS y
          FROM range({rows}) t(i)) TO '{out / (name + '.parquet')}'
          (FORMAT PARQUET, COMPRESSION {codec}, PARQUET_VERSION V1, ROW_GROUP_SIZE 2048)""")
        record(name, expected=expected)
    name = "duckdb-v2-delta"
    db.execute(f"""COPY (SELECT i::BIGINT AS x FROM range(100) t(i))
      TO '{out / (name + '.parquet')}' (FORMAT PARQUET, COMPRESSION ZSTD, PARQUET_VERSION V2)""")
    record(name, expected={"x": list(range(100))})

for codec in ("uncompressed", "zstd"):
    name = "polars-" + codec
    pl.DataFrame(expected).write_parquet(out / (name + ".parquet"), compression=codec,
                                       row_group_size=2048, data_page_size=1024)
    record(name, expected=expected)

for name, source, column, outcome in (
    ("java-tiny-dictionary", "data/alltypes_tiny_pages.parquet", "bigint_col", "values"),
    ("java-tiny-plain", "data/alltypes_tiny_pages_plain.parquet", "bigint_col", "values"),
    ("java-required", "data/nonnullable.impala.parquet", "ID", "values"),
    ("invalid-dictionary-width", "bad_data/ARROW-GH-41321.parquet", "int64", "invalid"),
):
    source = args.corpus / source
    subprocess.run([args.extractor, source, column, out / (name + ".parquet")], check=True)
    record(name, outcome, source=source)

source = args.corpus / "bad_data/PARQUET-1481.parquet"
shutil.copyfile(source, out / "invalid-physical-type.parquet")
record("invalid-physical-type", "invalid", source=source)
(out / "cases.txt").write_text("".join(cases))
(out / "provenance.json").write_text(json.dumps({
    "parquet_testing": "56653c437c8092f704a092d0d1d4e600124cd49f",
    "writers": {"pyarrow": pa.__version__, "duckdb": duckdb.__version__, "polars": pl.__version__},
    "files": records,
}, indent=2) + "\n")
