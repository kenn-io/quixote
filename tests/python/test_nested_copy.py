"""Rows of nested columns that a query picks, repeats and puts in another order, against a Python model."""

from decimal import Decimal
import random

import pyarrow as pa
import pytest
import quixote as qe

ROWS = 200
TYPES = {
    "list": pa.list_(pa.int64()),
    "narrow": pa.list_(pa.int8()),
    "bool": pa.list_(pa.bool_()),
    "text": pa.list_(pa.string()),
    "view": pa.list_(pa.string_view()),
    "blob": pa.large_list(pa.large_binary()),
    "decimal": pa.list_(pa.decimal128(12, 2)),
    "deep": pa.list_(pa.large_list(pa.list_(pa.int32()))),
    "struct": pa.struct([("a", pa.int16()), ("b", pa.string()), ("c", pa.bool_()), ("l", pa.list_(pa.float64()))]),
    "structs": pa.list_(pa.struct([("a", pa.int32()), ("s", pa.struct([("t", pa.string())]))])),
    "map": pa.map_(pa.string(), pa.list_(pa.int64())),
}


def leaf(rng, t, n):
    if pa.types.is_boolean(t):
        values = [rng.random() < 0.5 for _ in range(n)]
    elif pa.types.is_floating(t):
        values = [rng.randrange(1000) / 4 for _ in range(n)]
    elif pa.types.is_decimal(t):
        values = [Decimal(rng.randrange(-(10**11), 10**11)).scaleb(-2) for _ in range(n)]
    elif pa.types.is_integer(t):
        values = [rng.randrange(-128, 128) for _ in range(n)]
    else:
        values = [rng.choice(["", "é", "seven x", "longer than any view holds"]) * rng.randrange(3) for _ in range(n)]
        if pa.types.is_large_binary(t):
            values = [v.encode() for v in values]
    return values


def column(rng, t, n, nulls=True):
    """n rows after a random offset. The nulls of a list or struct have values in storage."""
    skip = rng.randrange(12)
    n += skip
    share = rng.choice([0, 0.1, 0.5]) if nulls else 0
    null = [rng.random() < share for _ in range(n)]
    if pa.types.is_struct(t):
        fields = [column(rng, f.type, n) for f in t]
        out = pa.StructArray.from_arrays(fields, fields=list(t), mask=pa.array(null))
    elif pa.types.is_map(t) or pa.types.is_list(t) or pa.types.is_large_list(t):
        offsets = [rng.randrange(3)]
        for _ in range(n):
            offsets.append(offsets[-1] + rng.choice([0, 0, 1, 2, 3, 9]))
        large = pa.types.is_large_list(t)
        starts = pa.array(offsets, pa.int64() if large else pa.int32())
        if pa.types.is_map(t):
            keys = pa.array([f"k{i}" for i in range(offsets[-1])], t.key_type)
            items = column(rng, t.item_type, offsets[-1])
            out = pa.MapArray.from_arrays(starts, keys, items, mask=pa.array(null))
        else:
            kind = pa.LargeListArray if large else pa.ListArray
            values = column(rng, t.value_type, offsets[-1] + rng.randrange(3))
            out = kind.from_arrays(starts, values, type=t, mask=pa.array(null))
    else:
        valid = pa.array([not x for x in null]).buffers()[1]
        out = pa.Array.from_buffers(t, n, [valid, *pa.array(leaf(rng, t, n), t).buffers()[1:]])
    return out.slice(skip)


def make(rng, rows=ROWS):
    columns = {name: column(rng, t, rows) for name, t in TYPES.items()}
    return pa.table({"id": pa.array(range(rows), pa.int64()), **columns})


def check(session, statement, source, picked):
    """The rows of the result are those of the source with these numbers, None for a row of nulls."""
    result = pa.table(session.sql(statement).stream())
    result.validate(full=True)
    for name in TYPES:
        values = source[name].to_pylist()
        expected = [None if i is None else values[i] for i in picked]
        assert result[name].to_pylist() == expected, name


@pytest.fixture(params=range(4))
def case(request):
    rng = random.Random(request.param)
    source = make(rng)
    with qe.Session(qe.Runtime(cpu_threads=1 + request.param % 2 * 3)) as session:
        session.register("t", source)
        yield rng, session, source


NAMES = ", ".join(TYPES)


def test_filter_and_sort(case):
    rng, session, source = case
    keep = sorted(rng.sample(range(ROWS), 90))
    listed = ", ".join(map(str, keep))
    check(session, f"SELECT {NAMES} FROM t WHERE id IN ({listed}) ORDER BY id", source, keep)
    check(session, f"SELECT {NAMES} FROM t ORDER BY id DESC", source, range(ROWS)[::-1])
    check(session, f"SELECT {NAMES} FROM t WHERE id > 20 ORDER BY id % 7, id LIMIT 30 OFFSET 5", source,
          sorted(range(21, ROWS), key=lambda i: (i % 7, i))[5:35])  # fmt: skip


def test_joins_repeat_rows(case):
    rng, session, source = case
    # The numbers past the end find nothing.
    picked = [rng.randrange(ROWS + 20) for _ in range(500)]
    session.register("p", pa.table({"pos": range(500), "id": picked}))
    found = [i for i in picked if i < ROWS]
    check(session, f"SELECT {NAMES} FROM p JOIN t USING (id) ORDER BY pos", source, found)
    check(session, f"SELECT {NAMES} FROM t JOIN p USING (id) ORDER BY pos", source, found)
    either = [i if i < ROWS else None for i in picked]
    check(session, f"SELECT {NAMES} FROM p LEFT JOIN t USING (id) ORDER BY pos", source, either)
    # The rows of t that p does not have come after the others.
    rest = sorted(set(range(ROWS)) - set(picked))
    check(session, f"SELECT {NAMES} FROM p RIGHT JOIN t USING (id) ORDER BY pos NULLS LAST, t.id", source, found + rest)
    check(session, f"SELECT {NAMES} FROM p FULL JOIN t USING (id) ORDER BY pos NULLS LAST, t.id", source, either + rest)


def test_windows_and_groups(case):
    _, session, source = case
    calls = ", ".join(f"lag({name}, 3) OVER (ORDER BY id) AS {name}" for name in TYPES)
    check(session, f"SELECT {calls} FROM t ORDER BY id", source, [None] * 3 + list(range(ROWS - 3)))
    calls = ", ".join(f"first_value({name}) OVER (ORDER BY id ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS {name}" for name in TYPES)
    check(session, f"SELECT {calls} FROM t ORDER BY id", source, [max(i - 5, 0) for i in range(ROWS)])
    calls = ", ".join(f"arg_max({name}, id) AS {name}" for name in TYPES)
    last = sorted(range(ROWS - 9, ROWS), key=lambda i: i % 9)
    got = pa.table(session.sql(f"SELECT {calls} FROM t GROUP BY id % 9 ORDER BY id % 9").stream())
    # An aggregate skips the rows where its value is null.
    for name in TYPES:
        values = source[name].to_pylist()
        for group, value in zip(last, got[name].to_pylist(), strict=True):
            rows = [i for i in range(group % 9, ROWS, 9) if values[i] is not None]
            assert value == (values[rows[-1]] if rows else None), name


def test_sources_stay_as_they_are(case):
    _, session, source = case
    before = source.to_pylist()
    kept = pa.table(session.sql(f"SELECT {NAMES} FROM t WHERE id % 3 = 0 ORDER BY id DESC").stream())
    again = kept.to_pylist()
    session.sql(f"SELECT {NAMES} FROM t ORDER BY id % 5, id").collect()
    assert source.to_pylist() == before
    assert kept.to_pylist() == again


REQUIRED = pa.struct(
    [
        pa.field("a", pa.int32(), nullable=False),
        pa.field("t", pa.string(), nullable=False),
        pa.field("s", pa.struct([pa.field("x", pa.int8(), nullable=False), pa.field("y", pa.int8())]), nullable=False),
        pa.field("l", pa.list_(pa.field("item", pa.int32(), nullable=False)), nullable=False),
    ]
)


def required_rows(hidden):
    """Three structs, the second NULL. With `hidden` it has values in storage, and a null that its list may not hold."""
    if not hidden:
        values = [{"a": 1, "t": "x", "s": {"x": 1, "y": None}, "l": [1]}, None, {"a": 2, "t": "", "s": {"x": 2, "y": 3}, "l": []}]
        return pa.array(values, REQUIRED)
    items = pa.ListArray.from_arrays(pa.array([0, 1, 3, 3], pa.int32()), pa.array([1, 7, None], pa.int32()), type=REQUIRED.field("l").type)
    inner = pa.StructArray.from_arrays([pa.array([1, 9, 2], pa.int8()), pa.array([None, 9, 3], pa.int8())], fields=list(REQUIRED.field("s").type))
    fields = [pa.array([1, 9, 2], pa.int32()), pa.array(["x", "hidden", ""]), inner, items]
    return pa.StructArray.from_arrays(fields, fields=list(REQUIRED), mask=pa.array([False, True, False]))


@pytest.mark.parametrize("hidden", [False, True])
@pytest.mark.parametrize(
    "query",
    [
        "SELECT r.id, v FROM r LEFT JOIN q USING (id) ORDER BY r.id",
        "SELECT id, v FROM q ORDER BY id DESC",
        "SELECT id, lag(v) OVER (ORDER BY id) AS v FROM q",
        "SELECT id, CASE WHEN id > 1 THEN v END AS v FROM q",
        "SELECT id, v FROM q WHERE id <> 1",
    ],
)
def test_a_null_struct_has_no_null_in_a_required_field(query, hidden):
    with qe.Session(qe.Runtime(cpu_threads=1)) as session:
        session.register("q", pa.table({"id": [1, 2, 3], "v": required_rows(hidden)}))
        session.register("r", pa.table({"id": [3, 9, 2, 1]}))
        out = pa.table(session.sql(query).collect())["v"].combine_chunks()
    out.validate(full=True)
    assert out.type == REQUIRED and out.null_count > 0
    assert all(row is None or row in required_rows(hidden).to_pylist() for row in out.to_pylist())
    for name in ("a", "t", "s", "l"):
        assert out.field(name).null_count == 0
    assert out.field("s").field("x").null_count == 0
    # What the NULL struct has in storage stays behind.
    assert out.field("l").values.to_pylist() == [1] * out.to_pylist().count({"a": 1, "t": "x", "s": {"x": 1, "y": None}, "l": [1]})
    assert "hidden" not in out.field("t").to_pylist()


@pytest.mark.parametrize("how", ["right", "full"])
def test_a_spilled_join_has_no_null_in_a_required_field(tmp_path, how):
    # Four rows are so large that the join hands them on without a copy. Their structs are NULL, with a null in storage.
    n, huge, size = 160_000, 40_000, 2_000 << 10
    null = [i % huge == 6 or i % 3 == 0 for i in range(n)]
    kind = pa.struct([pa.field("x", pa.int32(), nullable=False), pa.field("y", pa.int32())])
    numbers = pa.array([None if m else i for i, m in enumerate(null)], pa.int32())
    build = pa.table({
        "k": pa.array([3 if i % huge == 6 else i for i in range(n)], pa.int64()),
        "t": ["x" * size if i % huge == 6 else f"text-{i}" for i in range(n)],
        "v": pa.StructArray.from_arrays([numbers, numbers], fields=list(kind), mask=pa.array(null)),
    })  # fmt: skip
    parts = [batch for i in range(0, n, 500) for batch in build.slice(i, 500).combine_chunks().to_batches()]
    probe = pa.table({"k": pa.array(range(0, n, 7), pa.int64())})
    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=tmp_path.resolve()) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(probe).join(session.from_arrow(pa.Table.from_batches(parts)), "k", how=how)
        rows = nulls = alone = 0
        for batch in map(pa.record_batch, query.stream(memory_limit="14 MiB")):
            v = batch.column("v")
            assert v.field("x").null_count == 0 and v.field("y").null_count == v.null_count
            rows, nulls, alone = rows + len(v), nulls + v.null_count, alone + (len(v) == 1 and len(batch.column("t")[0].as_py()) == size)
        assert runtime.stats()["total_spilled_bytes"] > 0
    assert (rows, nulls, alone) == (n, sum(null), 4)


def test_a_join_does_not_repeat_the_hidden_list_of_a_null_struct():
    """2,500 copies of the list would have more elements than its offsets can count."""
    lists = pa.array([[0] * 1_000_000], pa.list_(pa.int32()))
    rows = pa.StructArray.from_arrays([lists], ["l"], mask=pa.array([True]))
    with qe.Session(qe.Runtime(cpu_threads=1)) as session:
        session.register("t", pa.table({"id": [1], "s": rows}))
        session.register("p", pa.table({"id": [1] * 2500}))
        out = pa.table(session.sql("SELECT s FROM p JOIN t USING (id)").collect())["s"]
    assert out.null_count == len(out) == 2500
