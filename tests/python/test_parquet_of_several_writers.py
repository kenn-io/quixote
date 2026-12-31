# SPDX-License-Identifier: MIT
"""A folder that several programs write into. The columns of the files are the same, but the writers note other Arrow types
for them: Polars calls every text large, and the items of a list have other names. The result does not depend on the order."""
import itertools

import pytest

import quixote as qe

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

COLUMNS = {
    "text": pa.array(["a", None, "bc"]),
    "bytes": pa.array([b"a", None, b"\xff"]),
    "list": pa.array([["a", None], None, []], pa.list_(pa.string())),
    "deep": pa.array([[["a"], None], None, [[]]], pa.list_(pa.list_(pa.string()))),
    "struct": pa.array([{"a": ["x"], "b": b"y"}, None, {"a": None, "b": None}], pa.struct([("a", pa.list_(pa.string())), ("b", pa.binary())])),
    "map": pa.array([[("k", "v")], None, [("k", None)]], pa.map_(pa.string(), pa.string())),
    "structs": pa.array([[{"a": "x"}, None], None, []], pa.list_(pa.struct([("a", pa.string())]))),
}


def large(kind):
    if pa.types.is_string(kind):
        return pa.large_string()
    if pa.types.is_binary(kind):
        return pa.large_binary()
    if pa.types.is_list(kind):
        return pa.large_list(large(kind.value_type))
    if pa.types.is_struct(kind):
        return pa.struct([(field.name, large(field.type)) for field in kind])
    return pa.map_(large(kind.key_type), large(kind.item_type))


def write_duckdb(table, path):
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as connection:
        connection.register("t", table)
        connection.execute(f"COPY t TO '{path}' (FORMAT parquet)")


WRITERS = {
    "pyarrow": pq.write_table,
    "pyarrow, large": lambda table, path: pq.write_table(table.cast(pa.schema([(f.name, large(f.type)) for f in table.schema])), path),
    "pyarrow, without a note": lambda table, path: pq.write_table(table, path, store_schema=False),
    "polars": lambda table, path: pytest.importorskip("polars").from_arrow(table).write_parquet(path),
    "duckdb": write_duckdb,
    "quixote": lambda table, path: qe.from_arrow(table).sink_parquet(path),
}


@pytest.fixture
def session():
    with qe.Session(qe.Runtime(cpu_threads=2)) as session:
        yield session


@pytest.mark.parametrize(("name", "one", "other"), [(name, *pair) for name in COLUMNS for pair in itertools.combinations(WRITERS, 2)])
def test_every_pair_in_both_orders(session, tmp_path, name, one, other):
    column = COLUMNS[name]
    paths = [str(tmp_path / f"{i}.parquet") for i in range(2)]
    for writer, path in zip((one, other), paths):
        WRITERS[writer](pa.table({"x": column}), path)
    types = set()
    for files in (paths, paths[::-1], [*paths, paths[0]]):
        listed = ", ".join(f"'{path}'" for path in files)
        session.register("t", files)
        for query in (session.scan_parquet(files), session.sql(f"SELECT * FROM read_parquet([{listed}])"), session.sql("SELECT x FROM t")):
            result = pa.table(query.collect())
            result.validate(full=True)
            assert result["x"].to_pylist() == column.to_pylist() * len(files)
            types.add(str(result.schema.field("x").type))
        assert pa.table(session.sql("SELECT count(*) AS n FROM t WHERE x IS NULL").collect())["n"].to_pylist() == [len(files)]
    assert len(types) == 1 and ("large" in types.pop()) == ("polars" in (one, other) or "pyarrow, large" in (one, other))


def test_names_and_nulls_inside_can_differ(session, tmp_path):
    kinds = [pa.list_(pa.field("a", pa.int64(), nullable=False)), pa.large_list(pa.field("b", pa.int64())), pa.list_(pa.field("a", pa.int64()))]
    rows = [[[1, 2], [], None], [[3, None], None], [[4]]]
    paths = [tmp_path / f"{i}.parquet" for i in range(3)]
    for path, kind, values in zip(paths, kinds, rows):
        pq.write_table(pa.table({"x": pa.array(values, kind)}), path)
    for order in itertools.permutations(range(3)):
        result = pa.table(session.scan_parquet([paths[i] for i in order]).collect())
        assert result["x"].to_pylist() == [row for i in order for row in rows[i]]
        assert str(result.schema.field("x").type) == "large_list<element: int64>"


def test_keys_are_sorted_only_if_they_are_in_all_files(session, tmp_path):
    paths = []
    for i, sorted_keys in enumerate((True, False)):
        paths.append(tmp_path / f"{i}.parquet")
        pq.write_table(pa.table({"x": pa.array([[("a", 1)]], pa.map_(pa.string(), pa.int64(), keys_sorted=sorted_keys))}), paths[-1])
    for files, expected in ((paths, False), (paths[::-1], False), (paths[:1] * 2, True)):
        assert pa.table(session.scan_parquet(files).collect()).schema.field("x").type.keys_sorted == expected


def test_lengths_of_time_are_numbers_if_one_file_does_not_name_them(session, tmp_path):
    """Parquet has no type for them, and only the note of the writer says what the numbers are."""
    lengths = pa.array([5, None, -7], pa.duration("us"))
    table = pa.table({"x": lengths, "y": pa.array([[5], None, [None, 6]], pa.list_(pa.duration("us"))), "z": pa.StructArray.from_arrays([lengths], ["a"])})
    paths = [tmp_path / f"{i}.parquet" for i in range(3)]
    for path, note in zip(paths, (True, False, True)):
        pq.write_table(table, path, store_schema=note)
    numbers = [5, None, -7]
    for order in itertools.permutations(range(3)):
        result = pa.table(session.scan_parquet([paths[i] for i in order]).collect())
        assert result.schema.field("x").type == pa.int64() and result["x"].to_pylist() == numbers * 3
        assert result["y"].to_pylist() == [[5], None, [None, 6]] * 3 and result["z"].to_pylist() == [{"a": number} for number in numbers] * 3
    session.register("t", paths)
    assert pa.table(session.sql("SELECT count(*) AS n, min(x) AS low, sum(x) AS s FROM t WHERE x < 5").collect()).to_pylist() == [{"n": 3, "low": -7, "s": -21}]
    # Those of two units are never read together, whatever stands between them.
    other = tmp_path / "other.parquet"
    pq.write_table(pa.table({"x": lengths.cast(pa.duration("ms"), safe=False), "y": table["y"], "z": table["z"]}), other)
    for order in itertools.permutations([*paths, other]):
        with pytest.raises(ValueError, match=r"cannot read the column 'x' of these Parquet files together: it is duration\((us|ms)\) in .* and duration\((us|ms)\) in "):
            session.scan_parquet(list(order))
    nested = tmp_path / "nested.parquet"
    pq.write_table(pa.table({"x": lengths, "y": pa.array([[5], None, [None, 6]], pa.list_(pa.duration("ns"))), "z": table["z"]}), nested)
    for order in itertools.permutations([paths[1], nested, paths[0]]):
        with pytest.raises(ValueError, match=r"cannot read the column 'y' of these Parquet files together: it is list<.*duration\((us|ns)\)> in .* and list<.*duration\((us|ns)\)> in "):
            session.scan_parquet(list(order))
    noted = pa.table(session.scan_parquet([paths[0], paths[2]]).collect())
    assert noted.schema.types == table.schema.types and noted["x"].to_pylist() == lengths.to_pylist() * 2


@pytest.mark.parametrize(("one", "other"), [
    (pa.array([1], pa.duration("us")), pa.array([1], pa.duration("ms"))), (pa.array([1], pa.duration("us")), pa.array([1], pa.int32())),
    (pa.array(["1"]), pa.array([1])), (pa.array(["1"]), pa.array([b"1"])), (pa.array([[1]]), pa.array([["1"]])), (pa.array([1]), pa.array([[1]])),
    (pa.array([{"a": "x"}]), pa.array([{"b": "x"}])), (pa.array([{"a": "x"}]), pa.array([{"a": "x", "b": 1}]))])
def test_another_column_is_an_error_that_names_the_file(session, tmp_path, one, other):
    paths = [tmp_path / "one.parquet", tmp_path / "other.parquet"]
    for path, column in zip(paths, (one, other)):
        pq.write_table(pa.table({"x": column}), path)
    for files in (paths, paths[::-1]):
        with pytest.raises(ValueError, match="cannot read the column 'x' of these Parquet files together") as error:
            session.scan_parquet(files)
        assert all(str(file) in str(error.value) for file in files)


# The table has the type of its first rows.
def test_rows_of_other_writers_go_into_one_table(session, tmp_path):
    pl = pytest.importorskip("polars")
    pl.DataFrame({"x": ["b"], "y": [["c", None]]}).write_parquet(tmp_path / "polars.parquet")
    session.register("t", pa.table({"x": ["a"], "y": pa.array([["z"]])}))
    for _ in range(2):
        session.execute(f"INSERT INTO t SELECT * FROM read_parquet('{tmp_path / 'polars.parquet'}')")
    assert pa.table(session.sql("SELECT * FROM t").collect()).to_pydict() == {"x": ["a", "b", "b"], "y": [["z"], ["c", None], ["c", None]]}
