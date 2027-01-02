# SPDX-License-Identifier: MIT
"""Texts of a type with 8-byte offsets in sorts that write to disk, from a Parquet file and from an Arrow table with dictionaries. The
dictionary of a file has 4-byte offsets, whatever the type."""
import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

ROWS = 240
# A long text that is made for each row fills the memory, and a block of a file of sorted rows has only one such row. It is the last key,
# because otherwise it would be made after the sort.
MADE = "SELECT d, i, v, repeat('x', 80000) || i AS long FROM a"
STATEMENTS = {
    "above a join": (f"SELECT d, i FROM ({MADE} WHERE NOT EXISTS (SELECT 1 FROM b WHERE a.d = b.k)) q ORDER BY v, i, long", None),
    "alone": (f"SELECT d, i FROM ({MADE}) q ORDER BY v, i, long", None),
    "with a limit": (f"SELECT d, i FROM ({MADE}) q ORDER BY v, i, long LIMIT 200", 200),
}


@pytest.fixture(scope="module", params=[pa.large_string(), pa.large_binary()], ids=str)
def rows(request):
    numbers = random.Random(3)
    words = [chr(97 + k) * k * 20 + str(k) for k in range(8)]
    entries = [None if k % 11 == 5 else numbers.randrange(len(words)) for k in range(ROWS)]
    if pa.types.is_large_binary(request.param):
        words = [word.encode() for word in words]
    dictionary = pa.DictionaryArray.from_arrays(pa.array(entries, pa.int32()), pa.array(words, request.param))
    return pa.table({"d": dictionary, "i": list(range(ROWS)), "v": [numbers.randrange(50) for _ in range(ROWS)]}), request.param


@pytest.mark.parametrize("threads", [1, 4])
@pytest.mark.parametrize("statement", STATEMENTS)
@pytest.mark.parametrize("source", ["file", "table"])
def test_sorted_texts_come_back_from_disk(rows, tmp_path, source, statement, threads):
    table, text = rows
    sql, limit = STATEMENTS[statement]
    plain = table.set_column(0, "d", table["d"].cast(text))
    path = tmp_path / "a.parquet"
    pq.write_table(plain, path)
    spill = tmp_path / "spill"
    spill.mkdir()
    with qe.Runtime(cpu_threads=threads, spill_directory=spill) as runtime, qe.Session(runtime, query_memory_limit=6 << 20) as session:
        session.register("a", session.scan_parquet(path) if source == "file" else session.from_arrow(table))
        session.register("b", pa.table({"k": plain["d"].slice(0, 1)}))
        got = [(row["d"], row["i"]) for batch in session.sql(sql).stream() for row in pa.table(batch).to_pylist()]
        assert runtime.stats()["total_spilled_bytes"] > 0
    wanted = sorted(plain.to_pylist(), key=lambda row: (row["v"], row["i"]))
    if statement == "above a join":
        wanted = [row for row in wanted if row["d"] != plain["d"][0].as_py()]
    assert got == [(row["d"], row["i"]) for row in wanted][:limit]
