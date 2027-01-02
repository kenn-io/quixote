"""Casts of lists, structs and maps from Python, from Arrow arrays and under a memory limit. Those in SQL are in tests/sql/nested_casts."""
import random

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

PAIR = pa.struct([("a", pa.int64()), ("b", pa.string())])
N = pa.table({
    "i": [1, 2, 3, 4],
    "l": pa.array([[1, 200], None, [], [None, 3]], pa.list_(pa.int64())),
    "ls": pa.array([["1", "x"], None, [], ["7"]], pa.list_(pa.string())),
    "st": pa.array([{"a": 1, "b": "x"}, None, {"a": None, "b": "7"}, {"a": 300, "b": "8"}], PAIR),
    "m": pa.array([[("1", 1)], None, [], [("2", 500), ("3", None)]], pa.map_(pa.string(), pa.int64())),
})


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("n", N)
        yield opened


def test_sql_cast_after_a_filter_reads_only_what_it_left():
    # One list is far too long for the limit. As text, its elements would need more than 16 MB.
    big = pa.table({"i": range(4), "l": pa.array([[1, 2], [7] * 1_000_000, None, [3]], pa.list_(pa.int64())),
                    "m": pa.array([[(1, 2)], [(k, k) for k in range(300_000)], None, []], pa.map_(pa.int64(), pa.int64()))})
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit=8 << 20) as small:
        small.register("big", big)
        got = pa.table(small.sql("SELECT i, l::VARCHAR[] AS l, m::MAP(VARCHAR, DOUBLE) AS m FROM big WHERE i <> 1 ORDER BY i").collect())
        assert got.to_pydict() == {"i": [0, 2, 3], "l": [["1", "2"], None, ["3"]], "m": [[("1", 2.0)], None, []]}
        with pytest.raises(qe.ResourceLimitError):
            small.sql("SELECT l::VARCHAR[] AS l FROM big").collect()


def test_a_list_without_elements_needs_no_offsets_inside(subtests):
    """Arrow lets the offsets of an array without rows be absent, and the elements of empty lists are such an array."""
    for inner, kind, wide in [
            (pa.list_(pa.int32()), "BIGINT[][]", pa.list_(pa.int64())),
            (pa.large_list(pa.int32()), "BIGINT[][]", pa.list_(pa.int64())),
            (pa.list_(pa.list_(pa.int32())), "BIGINT[][][]", pa.list_(pa.list_(pa.int64()))),
            (pa.map_(pa.string(), pa.int32()), "MAP(VARCHAR, BIGINT)[]", pa.map_(pa.string(), pa.int64())),
            (pa.struct([("a", pa.list_(pa.int32()))]), "STRUCT(a BIGINT[])[]", pa.struct([("a", pa.list_(pa.int64()))])),
            (pa.string(), "BLOB[]", pa.binary()),
        ]:
        for rows in [0, 3]:
            with subtests.test(inner=str(inner), kind=str(kind), wide=str(wide), rows=str(rows)):

                def empty(t):
                    if pa.types.is_struct(t):
                        return pa.Array.from_buffers(t, 0, [None], children=[empty(f.type) for f in t])
                    if pa.types.is_map(t):
                        entries = pa.StructArray.from_arrays([pa.array([], t.key_type), pa.array([], t.item_type)], fields=[t.key_field, t.item_field])
                        return pa.Array.from_buffers(t, 0, [None, None], children=[entries])
                    if pa.types.is_list(t) or pa.types.is_large_list(t):
                        return pa.Array.from_buffers(t, 0, [None, None], children=[empty(t.value_type)])
                    return pa.Array.from_buffers(t, 0, [None, None, pa.py_buffer(b"")]) if pa.types.is_string(t) else pa.array([], t)

                lists = pa.Array.from_buffers(pa.list_(inner), rows, [None, pa.py_buffer(bytes(4 * (rows + 1)))], children=[empty(inner)])
                with qe.Session(qe.Runtime(cpu_threads=1)) as session:
                    session.register("t", pa.table({"k": pa.array(range(rows), pa.int64()), "c": lists}))
                    for cast in ("CAST", "TRY_CAST"):
                        for where, left in (("", rows), (" WHERE k > 0", max(rows - 1, 0))):
                            out = pa.table(session.sql(f"SELECT {cast}(c AS {kind}) AS x FROM t{where}").collect())["x"]
                            assert out.type == pa.list_(wide) and out.to_pylist() == [[]] * left


def test_a_value_under_a_null_is_not_cast():
    """Arrow keeps the value under a NULL, which a table made in SQL does not have. A cast must not fail because of it."""
    texts, offsets, null = pa.array(["x", "7", "8"]), pa.array([0, 1, 2, 3], pa.int32()), pa.array([True, False, False])
    structs = pa.StructArray.from_arrays([texts], ["a"], mask=null)
    table = pa.table({
        "k": [1, 2, 3], "s": structs, "l": pa.ListArray.from_arrays(offsets, texts, mask=null), "m": pa.MapArray.from_arrays(offsets, texts, texts, mask=null),
        "ls": pa.ListArray.from_arrays(offsets, structs), "n": pa.StructArray.from_arrays([pa.ListArray.from_arrays(offsets, texts)], ["a"], mask=null),
    })
    sql = "SELECT s::STRUCT(a INTEGER) AS s, l::INTEGER[] AS l, m::MAP(INTEGER, INTEGER) AS m, ls::STRUCT(a INTEGER)[] AS ls, n::STRUCT(a INTEGER[]) AS n FROM t"
    with qe.Session(make_runtime()) as session:
        session.register("t", table)
        for rows, left in (("", [None, 7, 8]), (" WHERE k <> 2", [None, 8])):
            got = pa.table(session.sql(sql + rows).collect())
            got.validate(full=True)
            assert got.to_pydict() == {
                "s": [x and {"a": x} for x in left], "l": [x and [x] for x in left], "m": [x and [(x, x)] for x in left],
                "ls": [[x and {"a": x}] for x in left], "n": [x and {"a": [x]} for x in left]}


def test_python_nested_casts(session):
    query, t = session.sql("SELECT * FROM n"), qe.Type
    got = pa.table(query.select(
        qe.col("l").cast(t.large_list(t.utf8)).alias("l"), qe.col("ls").try_cast(t.list_(t.int8)).alias("ls"),
        qe.col("st").cast(t.struct([qe.Field("b", t.utf8), qe.Field("new", t.int8)])).alias("st"),
        qe.col("m").try_cast(t.map_(t.int32, t.int8)).alias("m"),
    ).collect())
    got.validate(full=True)
    assert got.to_pydict() == {
        "l": [["1", "200"], None, [], [None, "3"]], "ls": [[1, None], None, [], [7]],
        "st": [{"b": "x", "new": None}, None, {"b": "7", "new": None}, {"b": "8", "new": None}],
        "m": [[(1, 1)], None, [], [(2, None), (3, None)]],
    }
    # SQL finds the field "a" for "A". Python takes names as they are.
    with pytest.raises(TypeError, match="no field in common"):
        query.select(qe.col("st").cast(t.struct([qe.Field("A", t.int64)])))
    # Keys in order may not be in order as another type: 2 and 10.
    numbers = pa.table({"m": pa.array([[(2, "a"), (10, "b")]], pa.map_(pa.int64(), pa.string(), keys_sorted=True))})
    in_order = qe.from_arrow(numbers)
    assert pa.table(in_order.select(qe.col("m").cast(t.map_(t.utf8, t.utf8)).alias("m")).collect())["m"].to_pylist() == [[("2", "a"), ("10", "b")]]
    kept = pa.table(qe.from_arrow(numbers).select(qe.col("m").cast(t.map_(t.int64, t.large_utf8(), keys_sorted=True)).alias("m")).collect())
    assert kept.schema.field("m").type.keys_sorted
    for wanted in (t.map_(t.utf8, t.utf8, keys_sorted=True), t.map_(t.int32, t.utf8, keys_sorted=True)):
        with pytest.raises(TypeError, match="keys may not be in order"):
            qe.from_arrow(numbers).select(qe.col("m").cast(wanted))
    with pytest.raises(TypeError, match="keys may not be in order"):
        query.select(qe.col("m").cast(t.map_(t.utf8, t.int32, keys_sorted=True)))
    required = t.list_(qe.Field("item", t.int32, nullable=False))
    with pytest.raises(TypeError, match="'item' can be null"):
        query.select(qe.col("l").cast(required))
    pair = t.struct([qe.Field("a", t.int32, nullable=False)])
    with pytest.raises(TypeError, match="'a' can be null"):
        query.select(qe.struct_(a=qe.col("ls").list_length()).cast(pair))
    assert pa.table(query.select(qe.struct_(a=qe.lit(2)).cast(pair).alias("x")).collect())["x"].to_pylist()[0] == {"a": 2}


def test_what_becomes_a_text_without_a_cast_is_found_as_the_cast_finds_it():
    """Arrow has structs with a and A, and maps whose parts have other names than key and value."""
    both = pa.struct([("a", pa.int64()), ("A", pa.list_(pa.int64()))])
    named = pa.map_(pa.field("value", pa.int64(), False), pa.field("key", pa.list_(pa.int64())))
    with qe.Session() as session:
        session.register("t", pa.table({"s": pa.array([{"a": 0, "A": [1]}], both), "m": pa.array([[(1, [2])]], named)}))
        for value, type in (("s", 'STRUCT("A" VARCHAR)'), ("m", "MAP(BIGINT, VARCHAR)")):
            with pytest.raises(TypeError, match="use CAST"):
                session.sql(f"SELECT map_extract(MAP {{CAST({value} AS {type}): 7}}, {value}) FROM t")
            assert session.sql(f"SELECT map_extract(MAP {{CAST({value} AS {type}): 7}}, CAST({value} AS {type})) FROM t").collect().rows() == [(7,)]
        # Nothing nested becomes a text here.
        for value, type in (("s", 'STRUCT("a" VARCHAR)'), ("m", "MAP(VARCHAR, BIGINT[])")):
            assert session.sql(f"SELECT map_extract(MAP {{CAST({value} AS {type}): 7}}, {value}) FROM t").collect().rows() == [(7,)]


def test_defaults_of_lag_beside_sorted_maps(session):
    # The default comes from another map, so the result promises no order of its keys. Their fields still cannot be null in the table.
    key = pa.struct([pa.field("a", pa.int64(), nullable=False)])
    session.register("sorted_maps", pa.table({
        "i": [1, 2],
        "m": pa.array([[({"a": 1}, 10)], [({"a": 2}, 20)]], pa.map_(key, pa.int64(), keys_sorted=True)),
        "d": pa.array([[({"a": 8}, 80)], [({"a": 9}, None)]], pa.map_(key, pa.int32(), keys_sorted=True)),
    }))
    for default, last in ("d", [({"a": 9}, None)]), ("MAP {{'a': i}: 5}", [({"a": 2}, 5)]):
        result = pa.table(session.sql(f"SELECT lead(m, 1, {default}) OVER (ORDER BY i) AS x FROM sorted_maps ORDER BY i").collect())
        assert result["x"].to_pylist() == [[({"a": 2}, 20)], last]


def test_python_random_nested_casts(session):
    source = random.Random(20261223)
    numbers = [(pa.int16(), qe.Type.int16, int), (pa.int64(), qe.Type.int64, int), (pa.float64(), qe.Type.float64, float),
               (pa.string(), qe.Type.utf8, lambda v: str(int(v)))]

    def make(depth):
        """An Arrow type, the type to cast to, a source of values, and what a value becomes."""
        kind = source.choice("nlsm") if depth else "n"
        null = lambda share, value: None if source.random() < share else value()
        if kind == "n":
            (arrow, _, write), (_, target, convert) = source.sample(numbers, 2)
            if arrow == pa.float64():  # 7.0 is another text than 7.
                target, convert = qe.Type.int16, int
            return arrow, target, lambda: null(.15, lambda: write(source.randrange(-99, 99))), lambda v: None if v is None else convert(v)
        if kind == "s":
            parts = {f"f{i}": make(depth - 1) for i in range(source.randint(1, 3))}
            kept = source.sample(sorted(parts), source.randint(1, len(parts)))
            return (pa.struct([(name, part[0]) for name, part in parts.items()]), qe.Type.struct([qe.Field(name, parts[name][1]) for name in kept]),
                    lambda: null(.1, lambda: {name: part[2]() for name, part in parts.items()}),
                    lambda v: None if v is None else {name: parts[name][3](v[name]) for name in kept})
        arrow, target, value, convert = make(depth - 1)
        if kind == "m":
            return (pa.map_(pa.int64(), arrow), qe.Type.map_(qe.Type.utf8, target),
                    lambda: null(.1, lambda: [(source.randrange(9), value()) for _ in range(source.choice([0, 1, 3]))]),
                    lambda v: None if v is None else [(str(key), convert(item)) for key, item in v])
        lists = source.choice([(pa.list_, qe.Type.large_list), (pa.large_list, qe.Type.list_), (pa.list_, qe.Type.list_)])
        return (lists[0](arrow), lists[1](target), lambda: null(.1, lambda: [value() for _ in range(source.choice([0, 1, 5]))]),
                lambda v: None if v is None else [convert(item) for item in v])

    for _ in range(150):
        arrow, target, value, convert = make(4)
        rows = [value() for _ in range(source.choice([1, 9, 200]))]
        start, step = source.randrange(len(rows)), source.choice([1, 2])
        table = pa.table({"i": range(len(rows)), "x": pa.array(rows, arrow)}).slice(start)
        got = pa.table(qe.from_arrow(table).filter(qe.col("i") % step == 0).select(
            qe.col("x").cast(target).alias("cast"), qe.col("x").try_cast(target).alias("tried")).collect())
        got.validate(full=True)
        want = [convert(row) for i, row in enumerate(rows) if i >= start and i % step == 0]
        assert got.to_pydict() == {"cast": want, "tried": want}, (arrow, target)
