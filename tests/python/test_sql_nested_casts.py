"""Casts of lists, structs and maps, and the names of their types in SQL, against DuckDB."""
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
    "ll": pa.array([[[1], [2, 3]], None, [None, []], [[4]]], pa.large_list(pa.list_(pa.int32()))),
    "st": pa.array([{"a": 1, "b": "x"}, None, {"a": None, "b": "7"}, {"a": 300, "b": "8"}], PAIR),
    "lst": pa.array([[{"a": 1, "b": "5"}], None, [None, {"a": 2, "b": None}], []], pa.list_(PAIR)),
    "m": pa.array([[("1", 1)], None, [], [("2", 500), ("3", None)]], pa.map_(pa.string(), pa.int64())),
    "mx": pa.array([[("1", 1)], None, [], [("x", 5)]], pa.map_(pa.string(), pa.int64())),
})


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("n", N)
        yield opened


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as con:
        con.register("n", N)
        yield con


def shape(kind):
    """A type without the names that an engine gives to list elements and map entries."""
    if pa.types.is_list(kind) or pa.types.is_large_list(kind):
        return [shape(kind.value_type)]
    if pa.types.is_struct(kind):
        return tuple((kind.field(i).name, shape(kind.field(i).type)) for i in range(kind.num_fields))
    if pa.types.is_map(kind):
        return (shape(kind.key_type), shape(kind.item_type))
    return kind


def expect_duckdb(session, duck, sql):
    ours, theirs = pa.table(session.sql(sql).collect()), duck.sql(sql).to_arrow_table()
    ours.validate(full=True)
    assert ours.to_pylist() == theirs.to_pylist()
    assert [shape(kind) for kind in ours.schema.types] == [shape(kind) for kind in theirs.schema.types]
    return ours


@pytest.mark.parametrize("kind", [
    "INTEGER[]", "integer [ ]", "DECIMAL(5,2)[][]", "DOUBLE PRECISION[]", "TIMESTAMP(3)[]", "BLOB[]", "STRUCT(a INTEGER)",
    'struct("a b" INTEGER, "X" VARCHAR[])', "ROW(a INTEGER, b DATE)", "MAP(VARCHAR, INTEGER)", "MAP(INTEGER, STRUCT(a DOUBLE)[])[]",
])
def test_sql_names_of_nested_types(session, duck, kind):
    expect_duckdb(session, duck, f"SELECT NULL::{kind} AS a, CAST(NULL AS {kind}) AS b, TRY_CAST(NULL AS {kind}) AS c, typeof(NULL::{kind}) AS d")


@pytest.mark.parametrize("rows", ["", "WHERE i <> 1", "WHERE i IN (1, 3)"])
@pytest.mark.parametrize("expression", [
    "l::INTEGER[]", "l::BIGINT[]", "l::DOUBLE[]", "l::VARCHAR[]", "l::DECIMAL(5,1)[]", "ls::BLOB[]", "TRY_CAST(l AS TINYINT[])",
    "TRY_CAST(ls AS INTEGER[])", "ll::BIGINT[][]", "ll::VARCHAR[][]", "l::VARCHAR[]::DOUBLE[]",
    "st::STRUCT(a BIGINT, b VARCHAR)", "st::STRUCT(b VARCHAR, a DOUBLE)", "st::STRUCT(A INTEGER, c DATE)",
    "TRY_CAST(st AS STRUCT(a TINYINT, b INTEGER))", "lst::STRUCT(b INTEGER, a VARCHAR)[]", "lst::STRUCT(z INTEGER[], a SMALLINT)[]",
    "m::MAP(INTEGER, DOUBLE)", "TRY_CAST(m AS MAP(INTEGER, TINYINT))", "TRY_CAST(mx AS MAP(INTEGER, BIGINT))",
    # Values that are not columns: from a CASE, a pack or another function of a nested value.
    "(CASE WHEN i <> 2 THEN l END)::VARCHAR[]", "(CASE WHEN i > 2 THEN st END)::STRUCT(b VARCHAR, a VARCHAR)",
    "(CASE WHEN i > 3 THEN m END)::MAP(INTEGER, VARCHAR)", "struct_pack(p := l, q := i)::STRUCT(q VARCHAR, p DOUBLE[])",
    "struct_pack(p := NULL, q := struct_pack(r := i, s := NULL))::STRUCT(p DATE, q STRUCT(s DATE[], r VARCHAR), t BLOB)",
    "map_keys(m)::INTEGER[]", "map_values(m::MAP(INTEGER, VARCHAR))::DOUBLE[]", "coalesce(l::DOUBLE[], NULL)",
    # What reads a value that was cast.
    "(l::VARCHAR[])[1]", "len(l::VARCHAR[])", "list_contains(l::VARCHAR[], '200')", "l::INTEGER[] = l::INTEGER[]",
    "struct_extract(st::STRUCT(z VARCHAR, a VARCHAR), 'a')", "l::VARCHAR[] IS NULL", "struct_pack(p := l::VARCHAR[], q := i)",
])
def test_sql_casts_of_nested_values(session, duck, expression, rows):
    expect_duckdb(session, duck, f"SELECT i, {expression} AS x FROM n {rows} ORDER BY i")


@pytest.mark.parametrize("sql", [
    "SELECT i % 2 AS k, list(i ORDER BY i)::VARCHAR[] AS l FROM n GROUP BY k ORDER BY k",
    "SELECT list(l::DOUBLE[] ORDER BY i) AS x, any_value(l::VARCHAR[] ORDER BY i) AS y FROM n",
    "SELECT arg_min(st::STRUCT(b VARCHAR, a VARCHAR), i) AS x FROM n",
    "SELECT i, first_value(l::INTEGER[]) OVER (ORDER BY i DESC) AS x FROM n WHERE i > 2 ORDER BY i",
    "SELECT CASE WHEN i = 4 THEN l::TINYINT[] END AS x FROM n ORDER BY i",
])
def test_sql_nested_casts_in_other_places(session, duck, sql):
    expect_duckdb(session, duck, sql)


@pytest.mark.parametrize(("expression", "error", "message"), [
    ("l::TINYINT[]", ValueError, "does not fit int8"), ("ls::INTEGER[]", ValueError, "cannot be converted to int32"),
    # An error in a field that the cast leaves out is still one.
    ("struct_pack(a := i, b := CAST('x' AS INTEGER))::STRUCT(a BIGINT)", ValueError, "cannot be converted to int32"),
    ("struct_pack(a := i, b := 10 // (i - 1))::STRUCT(a BIGINT)", ValueError, "division"), ("struct_pack(a := i, b := l::INTEGER)::STRUCT(a BIGINT)", TypeError, "cannot cast list"),
    ("l::TINYINT[]::VARCHAR[]", ValueError, "does not fit int8"), ("st::STRUCT(a TINYINT)::STRUCT(a DOUBLE)", ValueError, "does not fit int8"),
    ("st::STRUCT(a TINYINT)", ValueError, "does not fit int8"), ("mx::MAP(INTEGER, BIGINT)", ValueError, "cannot be converted to int32"),
    ("lst::STRUCT(a DATE)[]", TypeError, "cannot cast int64 to date32"), ("l::INTEGER[][]", TypeError, "cannot cast int64 to list"),
    ("ll::INTEGER[]", TypeError, "cannot cast list"), ("l::INTEGER", TypeError, "cannot cast list"), ("i::INTEGER[]", TypeError, "cannot cast int64 to list"),
    ("m::INTEGER[]", TypeError, "cannot cast map"), ("st::STRUCT(x INTEGER)", TypeError, "no field in common"),
])
def test_sql_nested_cast_errors(session, duck, expression, error, message):
    with pytest.raises(error, match=message):
        session.sql(f"SELECT {expression} FROM n").collect()
    with pytest.raises(Exception, match="(?i)conver|cast|division"):
        duck.sql(f"SELECT {expression} FROM n").fetchall()


@pytest.mark.parametrize(("kind", "message"), [
    ("INTEGER[2]", "only empty brackets"), ("VARCHAR[1:2]", "only empty brackets"), ("MAP(INTEGER)", "keys and values"),
    ("MAP(INTEGER, INTEGER, INTEGER)", "keys and values"), ("STRUCT()", "expected identifier"), ("STRUCT(a INTEGER, A DATE)", "two fields of the struct have the name 'A'"),
    ("STRUCT(a WHAT)", "unsupported SQL type: what"), ("INTEGER" + "[]" * 33, "exceeds 32"), ("STRUCT(a " * 20000, "exceeds"),
], ids=lambda text: text[:30])
def test_sql_nested_type_errors(session, kind, message):
    with pytest.raises(ValueError, match=message):
        session.sql(f"SELECT NULL::{kind}")


@pytest.mark.parametrize("cast", ["CAST({} AS {})", "TRY_CAST({} AS {})"])
@pytest.mark.parametrize(("value", "kind"), [
    ("CASE WHEN i < 3 THEN struct_pack(a := 10 // (i - 1)) END", "STRUCT(a DOUBLE)"), ("CASE WHEN i < 3 THEN struct_pack(a := 10 // (i - 1), b := l) END", "STRUCT(b VARCHAR[], c DATE)"),
    ("CASE i WHEN 1 THEN struct_pack(a := 10 // (i - 1)) ELSE NULL END", "STRUCT(a DOUBLE)"), ("coalesce(CASE WHEN i = 1 THEN struct_pack(a := 10 // (i - 1)) END, struct_pack(a := i))", "STRUCT(a VARCHAR)"),
    ("CASE WHEN i < 5 THEN ls::INTEGER[] END", "DOUBLE[]"),
])
def test_sql_cast_of_a_value_that_failed(session, cast, value, kind):
    # The value has its own error, which no cast can hide. There is nothing to convert in such a row.
    with pytest.raises(ValueError, match="division|cannot be converted to int32"):
        session.sql(f"SELECT {cast.format(value, kind)} AS x FROM n").collect()
    assert pa.table(session.sql(f"SELECT {cast.format(value, kind)} AS x FROM n WHERE i = 4").collect()).num_rows == 1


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


@pytest.mark.parametrize("rows", [0, 3])
@pytest.mark.parametrize(
    ("inner", "kind", "wide"),
    [
        (pa.list_(pa.int32()), "BIGINT[][]", pa.list_(pa.int64())),
        (pa.large_list(pa.int32()), "BIGINT[][]", pa.list_(pa.int64())),
        (pa.list_(pa.list_(pa.int32())), "BIGINT[][][]", pa.list_(pa.list_(pa.int64()))),
        (pa.map_(pa.string(), pa.int32()), "MAP(VARCHAR, BIGINT)[]", pa.map_(pa.string(), pa.int64())),
        (pa.struct([("a", pa.list_(pa.int32()))]), "STRUCT(a BIGINT[])[]", pa.struct([("a", pa.list_(pa.int64()))])),
        (pa.string(), "BLOB[]", pa.binary()),
    ],
)
def test_a_list_without_elements_needs_no_offsets_inside(rows, inner, kind, wide):
    """Arrow lets the offsets of an array without rows be absent, and the elements of empty lists are such an array."""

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


def test_sql_tables_with_nested_columns(session, duck):
    for run in (session.execute, duck.execute):
        run("CREATE TABLE dst (i INTEGER, tags VARCHAR[], p STRUCT(x DOUBLE, y DATE), m MAP(VARCHAR, INTEGER))")
        run("INSERT INTO dst SELECT i, l, struct_pack(y := DATE '2024-02-29', x := i), m FROM n")
        run("INSERT INTO dst (i, tags) VALUES (5, NULL)")
        run("INSERT INTO dst (i, p) VALUES (6, struct_pack(y := NULL, x := 1)), (7, NULL)")
        run("UPDATE dst SET tags = tags::INTEGER[] WHERE i < 3")
    expect_duckdb(session, duck, "SELECT * FROM dst ORDER BY i")
    # The same types and order as in the table, so that nothing has to be cast.
    for run in (session.execute, duck.execute):
        run("CREATE TABLE same (s STRUCT(x BIGINT, y VARCHAR))")
        run("INSERT INTO same VALUES (struct_pack(x := 1::BIGINT, y := NULL)), (struct_pack(x := NULL, y := 'a')), (struct_pack(x := 2::BIGINT, y := 'b'))")
        run("UPDATE same SET s = struct_pack(x := 3::BIGINT, y := 'c') WHERE s.x = 2")
    expect_duckdb(session, duck, "SELECT s FROM (SELECT s FROM same UNION ALL SELECT struct_pack(x := 4::BIGINT, y := 'd')) u ORDER BY s.x NULLS FIRST")
    for run in (session.execute, duck.execute):
        run("DROP TABLE same")
    session.execute("DROP TABLE dst")
    duck.execute("DROP TABLE dst")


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
