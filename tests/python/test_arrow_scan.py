# SPDX-License-Identifier: MIT
"""A table in memory that a query brings along: each thread checks and converts the rows that it reads."""

import struct
from decimal import Decimal

import polars
import pyarrow as pa
import pytest
from runtime_factory import make_runtime

import quixote as qe

ROWS = 70_000


def _table():
    n = range(ROWS)
    return pa.table({
        "id": pa.array(n, pa.int64()),
        "code": pa.array([("red", "green", None, "a longer name of a color")[i * 7 % 4] for i in n]).dictionary_encode(),
        "view": pa.array([None if i % 11 == 0 else f"view {i % 5000}" for i in n], pa.string_view()),
        "text": pa.array([f"é{i % 900}" for i in n]),
        "part": pa.array([i % 13 / 4 for i in n], pa.float32()),
        "items": pa.array([None if i % 5 == 0 else [f"{i % 7}"] * (i % 3) for i in n], pa.list_(pa.string_view())),
    })


TABLE = _table()
SHAPES = {
    "one batch": lambda table: table.combine_chunks(),
    "small batches": lambda table: pa.Table.from_batches(table.to_batches(max_chunksize=997)),
    # The columns begin at an offset, and some batches have no rows.
    "uneven slices": lambda table: pa.concat_tables([table.slice(0, 1), table.slice(1, 40_000), table.slice(5, 0), table.slice(40_001)]),
    "columns in different chunks": lambda table: table.set_column(1, "code", pa.chunked_array([table["code"].combine_chunks().slice(0, 33_333),
                                                                                              table["code"].combine_chunks().slice(33_333)])),
    "polars": lambda table: polars.from_arrow(table),
}
QUERIES = [
    "SELECT count(*) AS n FROM t",
    "SELECT sum(id) AS s, count(code) AS c, max(view) AS m FROM t",
    "SELECT code, count(*) AS n, sum(id) AS s FROM t GROUP BY code ORDER BY code",
    "SELECT id, view, items FROM t WHERE code = 'green' AND id % 1000 < 4 ORDER BY id",
    "SELECT id, code FROM t WHERE id BETWEEN 32760 AND 32775 ORDER BY id",
    "SELECT text, view FROM t WHERE id < 0",
    "SELECT * FROM t ORDER BY id DESC LIMIT 5",
    "SELECT view, count(*) AS n FROM t WHERE part > 1 GROUP BY view ORDER BY n DESC, view LIMIT 7",
    "SELECT a.id, b.view FROM t a JOIN t b ON a.id = b.id + 1 WHERE a.code = 'red' AND b.id < 200 ORDER BY 1",
    "SELECT id, sum(part) OVER (ORDER BY id) AS s FROM t WHERE id < 50 ORDER BY id",
]


@pytest.mark.parametrize("shape", SHAPES)
def test_the_rows_are_those_of_a_registered_table(shape):
    table = SHAPES[shape](TABLE)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as registered, qe.Session(runtime) as session:
        registered.register("t", table)
        for query in QUERIES:
            want = pa.table(registered.sql(query).collect())
            assert want.num_rows or "id < 0" in query
            statement = session.sql(query, tables={"t": table})
            for _ in range(2):
                assert pa.table(statement.collect()).equals(want), query
    assert runtime.stats()["working_live_bytes"] == 0


def test_small_batches_keep_their_values():
    """The engine copies some of them into one before it sorts or joins them. NULLs are only in every third batch."""
    size, batches = 37, 300
    rows = range(size * batches)

    def column(values, kind):
        return pa.chunked_array([pa.array([None if b % 3 == 0 and i % 5 == 0 else values(i) for i in rows[b * size:(b + 1) * size]], kind)
                                 for b in range(batches)])

    table = pa.table({
        "id": pa.chunked_array([pa.array(rows[b * size:(b + 1) * size], pa.int64()) for b in range(batches)]),
        "flag": column(lambda i: i % 3 == 1, pa.bool_()),
        "tiny": column(lambda i: i % 200 - 100, pa.int8()),
        "money": column(lambda i: Decimal(i) / 100, pa.decimal128(20, 2)),
        "time": column(lambda i: i * 1_000_003, pa.timestamp("us")),
        "text": column(lambda i: f"é{i}" * (i % 4), pa.string()),
        "large": column(lambda i: f"large {i}", pa.large_string()),
        "view": column(lambda i: f"a view with more than twelve bytes {i}", pa.string_view()),
        "bytes": column(lambda i: bytes([i % 256]) * (i % 6), pa.binary()),
    })
    want = table.to_pylist()
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        session.register("registered", table)
        for name, tables in (("registered", None), ("given", {"given": table})):
            back = session.sql(f"SELECT * FROM {name} ORDER BY id DESC", tables=tables).collect()
            assert pa.table(back).to_pylist() == want[::-1], name
            pairs = session.sql(f"SELECT a.* FROM {name} AS a JOIN {name} AS b ON a.id = b.id + 1 WHERE b.tiny > 90 ORDER BY a.id", tables=tables)
            tiny = [row["tiny"] for row in want]
            assert pa.table(pairs.collect()).to_pylist() == [row for row, before in zip(want[1:], tiny) if before is not None and before > 90], name


@pytest.mark.parametrize("damage", ["an index that is not in the dictionary", "a null where there must be none"])
def test_small_batches_without_a_row_that_passes_are_not_read(damage):
    """A number of batch 30 is broken. The engine joins batches, but a value that no row needs must not fail the query."""
    def batch(b):
        index = [i % 3 for i in range(100)]
        if damage.startswith("an index"):
            index[5] = 99 if b == 30 else index[5]
            number = pa.DictionaryArray.from_arrays(pa.array(index, pa.int32()), pa.array([10, 20, 30], pa.int64()), safe=False)
        else:
            number = pa.array([None if b == 30 and i == 5 else 10 * (n + 1) for i, n in enumerate(index)], pa.int64())
        schema = pa.schema([pa.field("id", pa.int64()), pa.field("number", number.type, nullable=damage.startswith("an index"))])
        return pa.record_batch([pa.array(range(b * 100, (b + 1) * 100)), number], schema=schema)

    table = pa.Table.from_batches([batch(b) for b in range(40)])
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        rows = session.sql("SELECT id, number FROM given WHERE id < 250 ORDER BY id DESC", tables={"given": table}).collect()
        assert pa.table(rows).to_pydict() == {"id": list(range(249, -1, -1)), "number": [10 * (i % 100 % 3 + 1) for i in range(249, -1, -1)]}
        with pytest.raises(ValueError):
            session.sql("SELECT id, number FROM given WHERE id > 2950 ORDER BY id", tables={"given": table}).collect()


def test_rows_without_a_condition_keep_their_order():
    table = SHAPES["small batches"](TABLE)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(table).select("id", "view")
        assert pa.table(query.collect())["id"].to_pylist() == list(range(ROWS))
        assert pa.table(query.limit(10).collect())["id"].to_pylist() == list(range(10))
        with query.stream() as stream:
            assert next(iter(stream)).to_arrow()["id"][0].as_py() == 0


def test_least_and_greatest_texts_of_groups_with_several_dictionaries():
    """Each batch has its own dictionary, with the entries in another order, one of them twice and one a NULL."""
    words = ["abcdefgh-2", "abcdefgh-10", "abcdefgh-1", None, "abcdefgh-10", "abcdefgh-3"]
    batches = [pa.DictionaryArray.from_arrays(pa.array([(i * 7 + turn) % 6 if i % 11 else None for i in range(200)], pa.int32()), pa.array(words[turn:] + words[:turn])) for turn in range(3)]
    codes, plain = pa.chunked_array(batches), pa.chunked_array([batch.cast(pa.string()) for batch in batches])
    keys = [i // 6 % 4 for i in range(600)]
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("codes", pa.table({"k": keys, "t": codes}))
        session.register("plain", pa.table({"k": keys, "t": plain}))
        answers = [pa.table(session.sql(f"SELECT k, min(t) AS a, max(t) AS b, count(t) AS n FROM {name} GROUP BY k ORDER BY k").collect()).to_pylist() for name in ("codes", "plain")]
    assert answers[0] == answers[1]
    for k, row in enumerate(answers[0]):
        texts = [text for key, text in zip(keys, plain.to_pylist(), strict=True) if key == k and text is not None]
        assert row == {"k": k, "a": "abcdefgh-1", "b": "abcdefgh-3", "n": len(texts)}


def test_later_dictionaries_change_the_least_and_greatest_texts_of_groups():
    """The same number stands for another text in the second batch, which gives `both` a new least and greatest text, `later` a new greatest
    one, and `earlier` none."""
    first, second = [("both", "m"), ("earlier", "b"), ("earlier", "q"), ("later", "b")], [("both", "a"), ("both", "z"), ("earlier", "m"), ("later", "q")]
    def batch(rows, entries):
        return pa.record_batch({"k": [k for k, _ in rows] * 50, "t": pa.DictionaryArray.from_arrays(pa.array([entries.index(t) for _, t in rows] * 50, pa.int32()), pa.array(entries))})
    table = pa.Table.from_batches([batch(first, ["m", "b", "q", "z"]), batch(second, ["z", "q", "m", "a"])])
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        for least, greatest in (("min(t)", "max(t)"), ("max(t)", "min(t)")):
            rows = pa.table(session.sql(f"SELECT k, {least} AS x, {greatest} AS y FROM given GROUP BY k ORDER BY k", tables={"given": table}).collect()).to_pylist()
            want = {"both": ("a", "z"), "earlier": ("b", "q"), "later": ("b", "q")}
            assert {row["k"]: (row["x"], row["y"]) for row in rows} == {k: v if least == "min(t)" else v[::-1] for k, v in want.items()}


def test_numbers_are_not_copied():
    numbers = pa.table({"id": pa.array(range(100), pa.int64())})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        out = pa.table(session.from_arrow(numbers).select("id").collect())
        assert out["id"].chunk(0).buffers()[1].address == numbers["id"].chunk(0).buffers()[1].address


def test_a_grouping_with_little_memory(tmp_path):
    table = SHAPES["small batches"](TABLE)
    query = "SELECT view, id % 7 AS k, count(*) AS n FROM t GROUP BY 1, 2 ORDER BY 1, 2"
    with make_runtime(cpu_threads=4, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        want = pa.table(session.sql(query, tables={"t": table}).collect())
        assert pa.table(session.sql(query, tables={"t": table}).collect(memory_limit="6 MiB")).equals(want)


def _bad(kind):
    falling = pa.py_buffer(struct.pack("=4i", 0, 3, 2, 4))
    if kind == "text":
        return pa.Array.from_buffers(pa.string(), 3, [None, falling, pa.py_buffer(b"abcd")])
    return pa.DictionaryArray.from_arrays(pa.array([0, 9, 1], pa.int8()), pa.array(["a", "b"]), safe=False)


@pytest.mark.parametrize("kind, message", [("text", "descending"), ("code", "out of range")])
def test_damage_fails_a_query_that_reads_it(kind, message):
    good = pa.record_batch({"id": pa.array(range(50_000)), "bad": pa.array(["x"] * 50_000).cast(_bad(kind).type)})
    table = pa.Table.from_batches([good, pa.record_batch({"id": [-1, -2, -3], "bad": _bad(kind)}), good])
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        for query in ("SELECT max(bad) FROM t", "SELECT id FROM t WHERE bad = 'y'", "SELECT id, bad FROM t WHERE id < 5"):
            with pytest.raises(ValueError, match=message):
                session.sql(query, tables={"t": table}).collect()
        # No row of the damaged batch passes, so nobody reads its text.
        assert pa.table(session.sql("SELECT count(bad) AS n FROM t WHERE id > 5", tables={"t": table}).collect()).to_pylist() == [{"n": 99_988}]
    assert runtime.stats()["working_live_bytes"] == 0
