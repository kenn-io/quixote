# SPDX-License-Identifier: MIT
"""Query.unnest: a row for each element of a list."""

import random

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

PAIR = pa.struct([("a", pa.int32()), ("b", pa.string())])
ELEMENTS = {
    "int8": pa.int8(),
    "int64": pa.int64(),
    "double": pa.float64(),
    "bool": pa.bool_(),
    "text": pa.string(),
    "large_text": pa.large_string(),
    "binary": pa.binary(),
    "date": pa.date32(),
    "decimal": pa.decimal128(12, 2),
    "struct": PAIR,
    "list": pa.list_(pa.int32()),
}


@pytest.fixture(scope="module", params=[1, 4])
def session(request):
    with make_runtime(cpu_threads=request.param, io_threads=1) as runtime, qe.Session(runtime) as opened:
        yield opened


def element(rng, name):
    if rng.random() < 0.15:
        return None
    n = rng.randrange(-50, 50)
    return {
        "double": n / 4,
        "bool": n > 0,
        "text": "x" * (n % 7) + str(n),
        "large_text": "ä" * (n % 3),
        "binary": bytes([n % 256]) * (n % 5),
        "struct": {"a": n, "b": str(n)},
        "list": [n] * (n % 4),
    }.get(name, n)


def lists(rng, name, rows, longest=6):
    return [None if rng.random() < 0.1 else [element(rng, name) for _ in range(rng.randrange(longest))] for _ in range(rows)]


def expand(table, columns, keep_empty=False, position=None):
    """What unnest gives, row by row."""
    out = []
    for row in table.to_pylist():
        height = max(len(row[c] or []) for c in columns)
        for i in range(max(height, int(keep_empty))):
            values = {c: ((row[c] or [])[i : i + 1] or [None])[0] if c in columns else row[c] for c in table.column_names}
            if position:
                values[position] = i + 1 if height else None
            out.append(values)
    return out


def scan(session, table):
    session.unregister("input")
    session.register("input", table)  # unlike from_arrow, it can be read more than once
    return session.sql("SELECT * FROM input")


def collect(query):
    result = pa.table(query.collect())
    result.validate(full=True)
    return result


@pytest.mark.parametrize("large", [False, True])
@pytest.mark.parametrize("name", ELEMENTS)
def test_every_type_of_element(session, name, large):
    rng = random.Random(name)
    kind = (pa.large_list if large else pa.list_)(ELEMENTS[name])
    rows = 400
    table = pa.table(
        {
            "id": range(rows),
            "l": pa.array(lists(rng, name, rows), kind),
            "s": pa.array([element(rng, "text") for _ in range(rows)]),
            "nested": pa.array(lists(rng, "struct", rows, 3), pa.list_(PAIR)),
        }
    )
    # A slice, so that nothing starts at the front of its buffer.
    for view in (table, table.slice(37, 200)):
        query = scan(session, view)
        for keep_empty in (False, True):
            result = collect(query.unnest("l", keep_empty=keep_empty, position="n"))
            assert result.schema.field("l").type == ELEMENTS[name]
            assert result.schema.field("n").type == pa.int64()
            assert result.to_pylist() == expand(view, ["l"], keep_empty, "n")


@pytest.mark.parametrize("keep_empty", [False, True])
def test_several_lists_go_side_by_side(session, keep_empty):
    rng = random.Random(3)
    table = pa.table(
        {
            "a": pa.array(lists(rng, "int64", 300), pa.list_(pa.int64())),
            "id": range(300),
            "b": pa.array(lists(rng, "text", 300), pa.list_(pa.string())),
            "c": pa.array(lists(rng, "struct", 300), pa.list_(PAIR)),
        }
    )
    result = collect(scan(session, table).unnest(["b", "a", "c"], keep_empty=keep_empty))
    assert result.column_names == ["a", "id", "b", "c"]
    assert result.to_pylist() == expand(table, ["a", "b", "c"], keep_empty)


def test_a_null_list_can_hide_elements(session):
    offsets = pa.array([0, 2, 5, 6], pa.int32()).buffers()[1]
    values = pa.array([1, 2, 3, 4, 5, 6], pa.int64())
    hidden = pa.ListArray.from_buffers(pa.list_(pa.int64()), 3, [pa.py_buffer(b"\x05"), offsets], children=[values])
    query = scan(session, pa.table({"id": [1, 2, 3], "l": hidden}))
    assert collect(query.unnest("l")).to_pylist() == [{"id": 1, "l": 1}, {"id": 1, "l": 2}, {"id": 3, "l": 6}]
    assert [r["l"] for r in collect(query.unnest("l", keep_empty=True)).to_pylist()] == [1, 2, None, 6]


def test_order_across_many_batches_and_long_lists(session):
    rng = random.Random(5)
    lengths = [rng.choice([0, 0, 1, 1, 2, 3, 40]) for _ in range(60_000)]
    lengths[100] = lengths[50_000] = 100_000  # longer than a batch of output
    start, values = 0, []
    for length in lengths:
        values.append(range(start, start + length))
        start += length
    table = pa.table({"id": range(len(lengths)), "l": pa.array(values, pa.list_(pa.int64()))})
    batches = pa.Table.from_batches(table.to_batches(max_chunksize=5_000))
    result = collect(scan(session, batches).unnest("l"))
    assert result.column("l").to_pylist() == list(range(start))
    ids = result.column("id").to_pylist()
    assert ids == [i for i, length in enumerate(lengths) for _ in range(length)]
    assert max(len(batch) for batch in result.to_batches()) <= 32_768


def test_only_the_columns_that_are_read(session):
    table = pa.table({"id": [1, 2, 3], "l": [["x", "y"], [], None], "m": [[1], [2, 3, 4], None]})
    query = scan(session, table)
    assert collect(query.unnest("l").select("id")).to_pylist() == [{"id": 1}, {"id": 1}]
    assert collect(query.unnest(["l", "m"]).select("l")).to_pylist() == [{"l": v} for v in ("x", "y", None, None, None)]
    counted = query.unnest(["l", "m"], position="n").select(qe.count_rows().alias("c"))
    assert collect(counted).to_pylist() == [{"c": 5}]
    assert collect(query.unnest("l", position="n").select("n")).to_pylist() == [{"n": 1}, {"n": 2}]


def test_steps_around_it(session):
    table = pa.table({"id": range(1000), "l": [[i % 7, i % 3] for i in range(1000)]})
    query = scan(session, table).filter(qe.col("id") < 500).unnest("l")
    expected = [v for i in range(500) for v in (i % 7, i % 3)]
    grouped = query.group_by([qe.col("l")], [qe.count_rows().alias("c")]).sort("l")
    assert collect(grouped).to_pylist() == [{"l": v, "c": expected.count(v)} for v in range(7)]
    assert collect(query.filter(qe.col("l") == 6).select("id")).column(0).to_pylist() == list(range(6, 500, 7))
    assert collect(query.sort("l").limit(3)).column("l").to_pylist() == [0, 0, 0]
    twice = scan(session, pa.table({"l": [[[1, 2], [3]], [[4]]]})).unnest("l").unnest("l")
    assert collect(twice).column(0).to_pylist() == [1, 2, 3, 4]
    joined = query.join(scan(session, pa.table({"l": [6], "name": ["six"]})), on="l")
    assert collect(joined.select(qe.count_rows().alias("c"))).to_pylist() == [{"c": expected.count(6)}]


def test_a_limit_stops_it_early(session):
    seen = []

    def batches():
        for i in range(1000):
            seen.append(i)
            yield pa.record_batch({"l": pa.array([[i] * 3] * 1000, pa.list_(pa.int64()))})

    schema = pa.schema({"l": pa.list_(pa.int64())})
    query = session.from_arrow(pa.RecordBatchReader.from_batches(schema, batches())).unnest("l").limit(5)
    assert collect(query).column(0).to_pylist() == [0] * 5
    assert len(seen) < 1000


def test_wide_rows_come_in_small_batches():
    # 2,000 copies of 300 kB each would take 600 MB at once.
    table = pa.table({"s": ["x" * 300_000, "y"], "l": pa.array([range(2_000), [1]], pa.list_(pa.int64()))})
    with make_runtime(cpu_threads=4, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit=64 << 20) as session:
        query = scan(session, table).unnest("l").select(qe.col("s").length().alias("n"), "l")
        result = pa.table(query.group_by("n").agg(qe.count_rows().alias("c")).sort("n").collect())
        assert result.to_pylist() == [{"n": 1, "c": 1}, {"n": 300_000, "c": 2_000}]


def test_wide_rows_with_one_element_come_in_small_batches():
    # Every row goes on once at most, but the one without an element makes the others a copy of 100 MB.
    table = pa.table({"s": ["x" * 100_000] * 1_000, "l": pa.array([[]] + [[i] for i in range(999)], pa.list_(pa.int64()))})
    with make_runtime(cpu_threads=4, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit=64 << 20) as session:
        query = scan(session, table).unnest("l").select(qe.col("s").length().alias("n"), "l")
        result = pa.table(query.group_by("n").agg(qe.col("l").sum().alias("l")).collect())
        assert result.to_pylist() == [{"n": 100_000, "l": 498_501}]


@pytest.mark.parametrize("case", ["a longer list beside it", "null lists between"])
def test_long_elements_come_in_small_batches(case):
    # Here the elements have to be copied: 20 MB of them, if they all went into one batch.
    if case == "null lists between":
        ends = pa.array(range(1_001), pa.int32())
        lists = pa.ListArray.from_arrays(ends, pa.array(["x" * 20_000] * 1_000), mask=pa.array([i % 2 == 1 for i in range(1_000)]))
        table, columns, found = pa.table({"s": lists}), ["s"], 500
    else:
        table = pa.table({"s": pa.array([["x" * 20_000] * 1_000]), "n": pa.array([range(2_000)], pa.list_(pa.int64()))})
        columns, found = ["s", "n"], 1_000
    with qe.Session() as session:
        query = scan(session, table).unnest(columns)
        assert pa.table(query.limit(1).collect(memory_limit="4 MiB"))["s"].to_pylist() == ["x" * 20_000]
        lengths = query.select(qe.col("s").length().sum().alias("n")).collect(memory_limit="4 MiB")
        assert pa.table(lengths)["n"].to_pylist() == [20_000 * found]


def test_many_rows_without_elements(session):
    lists = pa.array([[]] * 100_000 + [[1, 2]] + [None] * 100_000, pa.list_(pa.int64()))
    query = scan(session, pa.table({"id": range(200_001), "l": lists})).unnest("l")
    assert collect(query).to_pylist() == [{"id": 100_000, "l": 1}, {"id": 100_000, "l": 2}]


def test_the_result_outlives_its_input(session):
    query = scan(session, pa.table({"l": pa.array([["a" * 40, "b"], ["c"]])})).unnest("l")
    reader = pa.RecordBatchReader.from_stream(query.stream())
    del query
    assert [v for batch in reader for v in batch.column(0).to_pylist()] == ["a" * 40, "b", "c"]


def test_empty_inputs(session):
    table = pa.table({"id": pa.array([], pa.int64()), "l": pa.array([], pa.list_(pa.string()))})
    assert collect(scan(session, table).unnest("l")).num_rows == 0
    table = pa.table({"id": [1, 2], "l": pa.array([[], None], pa.list_(pa.string()))})
    assert collect(scan(session, table).unnest("l")).num_rows == 0
    kept = collect(scan(session, table).unnest("l", keep_empty=True, position="n"))
    assert kept.to_pylist() == [{"id": 1, "l": None, "n": None}, {"id": 2, "l": None, "n": None}]


def test_which_columns_can_be_null(session):
    schema = pa.schema([pa.field("l", pa.list_(pa.field("item", pa.int64(), nullable=False))), pa.field("m", pa.list_(pa.int64()))])
    query = scan(session, pa.table([[[1]], [[2]]], schema=schema))
    nullable = lambda q: [f.nullable for f in q.schema.fields]  # noqa: E731
    assert nullable(query.unnest("l", position="n")) == [False, True, False]
    assert nullable(query.unnest("l", keep_empty=True, position="n")) == [True, True, True]
    assert nullable(query.unnest(["l", "m"])) == [True, True]


def test_errors(session):
    query = scan(session, pa.table({"id": [1], "l": [[1]]}))
    for call, message in [
        (lambda: query.unnest([]), "at least one"),
        (lambda: query.unnest("zz"), "unknown column: zz"),
        (lambda: query.unnest("id"), "requires a list, but column 'id' is int64"),
        (lambda: query.unnest(["l", "l"]), "twice"),
        (lambda: query.unnest("l", position="id"), "duplicate|unique"),
        (lambda: query.unnest("l", position=""), "name of a column"),
        (lambda: query.unnest(7), "columns must be a name or a sequence of names"),
    ]:
        with pytest.raises((ValueError, TypeError), match=message):
            call()


def test_explain_names_the_lists(session):
    query = scan(session, pa.table({"id": [1], "l": [[1]]}))
    assert "unnest l" in query.unnest("l").explain()
