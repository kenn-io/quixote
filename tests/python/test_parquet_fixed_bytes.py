# SPDX-License-Identifier: MIT
"""FIXED_LEN_BYTE_ARRAY: bytes without an annotation read as BINARY, and UUIDs as text, because SQL compares them with text."""
import os
import random
import uuid

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from parquet_footer import MAX, MIN, data_page, declare_type, dictionary_page, edit_statistics, replace_pages

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

KINDS = {"1 byte": pa.binary(1), "3 bytes": pa.binary(3), "16 bytes": pa.binary(16), "300 bytes": pa.binary(300), "uuid": pa.uuid()}


def column(values, kind):
    return pa.array(values, kind.storage_type).cast(kind) if kind == pa.uuid() else pa.array(values, kind)


def shown(values, kind):
    """What the column has for these bytes."""
    return [value and str(uuid.UUID(bytes=value)) for value in values] if kind == pa.uuid() else values


def width(kind):
    return 16 if kind == pa.uuid() else kind.byte_width


def rows(session, query):
    return [tuple(row.values()) for row in session.sql(query).to_arrow().to_pylist()]


def literal(value):
    return f"'{value}'" if isinstance(value, str) else f"X'{value.hex()}'"


@pytest.mark.parametrize("page", ["1.0", "2.0"])
@pytest.mark.parametrize("nulls", [False, True])
@pytest.mark.parametrize("encoding", ["dictionary", "PLAIN", "BYTE_STREAM_SPLIT", "DELTA_BYTE_ARRAY"])
@pytest.mark.parametrize("name", KINDS)
def test_values(tmp_path, name, encoding, nulls, page):
    kind, generator = KINDS[name], random.Random(name)
    few = [generator.randbytes(width(kind)) for _ in range(5)]
    # Few different values in the first half, so that the pages of a dictionary have something to repeat.
    values = [generator.choice(few) for _ in range(1500)] + [generator.randbytes(width(kind)) for _ in range(1500)]
    if nulls:
        values = [None if generator.random() < 0.2 else value for value in values]
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"x": column(values, kind), "i": range(len(values))}), path, data_page_version=page, data_page_size=2048,
                   row_group_size=1300, write_page_index=True, use_dictionary=["x"] if encoding == "dictionary" else False,
                   column_encoding=None if encoding == "dictionary" else {"x": encoding})
    chunk = pq.read_metadata(path).row_group(0).column(0)
    assert chunk.physical_type == "FIXED_LEN_BYTE_ARRAY" and ("RLE_DICTIONARY" if encoding == "dictionary" else encoding) in chunk.encodings
    want = shown(values, kind)
    with qe.Session() as session:
        session.register("t", path)
        back = session.sql("SELECT x FROM t").to_arrow()
        back.validate(full=True)
        assert back.schema.field("x").type == (pa.string() if kind == pa.uuid() else pa.binary()) and back["x"].to_pylist() == want
        some = want[0] or want[1] or want[2]
        for text, matches in ((f"x = {literal(some)}", lambda x: x == some), (f"x > {literal(some)}", lambda x: x is not None and x > some),
                              (f"x IN ({literal(some)}, {literal(want[-1] or some)})", lambda x: x in (some, want[-1] or some)),
                              ("x IS NULL", lambda x: x is None)):
            assert rows(session, f"SELECT i, x FROM t WHERE {text} ORDER BY i") == [(i, x) for i, x in enumerate(want) if matches(x)], text
        # A filter on another column first, so that only some values of a page are needed.
        assert rows(session, "SELECT i, x FROM t WHERE i % 97 = 5 ORDER BY i") == [(i, x) for i, x in enumerate(want) if i % 97 == 5]
        assert rows(session, "SELECT x, i FROM t ORDER BY i DESC LIMIT 3") == [(want[-1 - k], len(want) - 1 - k) for k in range(3)]
        query = "SELECT x, count(*) AS n FROM {} GROUP BY x ORDER BY n DESC, x NULLS LAST LIMIT 7"
        counts = sorted(((x, want.count(x)) for x in set(want)), key=lambda group: (-group[1], group[0] is None, group[0] or want[0]))[:7]
        assert rows(session, query.format("t")) == counts
        if encoding != "BYTE_STREAM_SPLIT":  # DuckDB does not read these types with it.
            with duckdb.connect() as db:
                theirs = db.execute(query.format(f"'{path}'")).fetchall()
            assert [(str(x) if isinstance(x, uuid.UUID) else x, n) for x, n in theirs] == counts
        present = [x for x in want if x is not None]
        assert rows(session, "SELECT min(x), max(x), count(x), count(DISTINCT x) FROM t") == [(min(present), max(present), len(present), len(set(present)))]


def test_a_uuid_is_text(tmp_path):
    ids = [uuid.UUID(int=n * 0x1234567890ABCDEF1234567890ABCDEF % 2**128) for n in range(1, 6)]
    path, names = tmp_path / "t.parquet", tmp_path / "names.parquet"
    pq.write_table(pa.table({"id": column([i.bytes for i in ids], pa.uuid()), "n": range(5)}), path)
    pq.write_table(pa.table({"id": [str(i) for i in ids[1:4]] + [str(ids[0]).upper()], "name": ["b", "c", "d", "A"]}), names)
    with qe.Session() as session:
        session.register("t", path)
        session.register("names", names)
        assert rows(session, f"SELECT n FROM t WHERE id = '{ids[2]}'") == [(2,)]
        assert rows(session, "SELECT n FROM t WHERE id LIKE '12345678-90ab-cdef-%'") == [(0,)]
        # The same IDs as text in another file, if they are written in the same way.
        assert rows(session, "SELECT name, n FROM t JOIN names USING (id) ORDER BY n") == [("b", 1), ("c", 2), ("d", 3)]
        assert rows(session, "SELECT name, n FROM t JOIN names ON t.id = lower(names.id) ORDER BY n") == [("A", 0), ("b", 1), ("c", 2), ("d", 3)]
        assert rows(session, "SELECT id, count(*) FROM (SELECT id FROM t UNION ALL SELECT id FROM names) GROUP BY id HAVING count(*) > 1 ORDER BY id") == \
            sorted((str(i), 2) for i in ids[1:4])
        # Bytes are an error, and not a comparison that finds nothing.
        for query in (f"SELECT n FROM t WHERE id = X'{ids[2].hex}'", f"SELECT n FROM t WHERE id IN (X'{ids[2].hex}')",
                      f"SELECT n FROM t WHERE id = from_hex('{ids[2].hex}')", "SELECT n FROM t JOIN (SELECT encode(id) AS id FROM t) AS u USING (id)"):
            with pytest.raises(TypeError):
                rows(session, query)
        copy = tmp_path / "copy.parquet"
        session.sql("SELECT * FROM t").write_parquet(copy)
        assert pq.read_table(copy)["id"].to_pylist() == [str(i) for i in ids]


@pytest.mark.parametrize("name", ["3 bytes", "uuid"])
def test_inside_nested_values(tmp_path, name):
    kind = KINDS[name]
    values = [bytes([n]) * width(kind) for n in (7, 0, 255)]
    items = column([values[0], None, values[1], values[2]], kind)
    a, _, b, c = shown([values[0], None, values[1], values[2]], kind)
    table = pa.table({
        "list": pa.ListArray.from_arrays([0, 3, 3, 4], items),
        "struct": pa.StructArray.from_arrays([items.slice(1), pa.array(["a", None, "c"])], ["x", "s"]),
        "map": pa.MapArray.from_arrays([0, 1, 1, 4], pa.array(["w", "x", "y", "z"]), items),
    })
    path = tmp_path / "t.parquet"
    for options in ({}, {"use_dictionary": False}, {"use_dictionary": False, "data_page_version": "2.0"}):
        pq.write_table(table, path, **options)
        with qe.Session() as session:
            back = session.scan_parquet(path).collect().to_arrow()
            back.validate(full=True)
            assert back["list"].to_pylist() == [[a, None, b], [], [c]]
            assert back["struct"].to_pylist() == [{"x": None, "s": "a"}, {"x": b, "s": None}, {"x": c, "s": "c"}]
            assert back["map"].to_pylist() == [[("w", a)], [], [("x", None), ("y", b), ("z", c)]]


@pytest.mark.parametrize("name", ["3 bytes", "uuid"])
def test_statistics_and_the_page_index_skip_rows(tmp_path, name):
    kind = KINDS[name]
    values = [n.to_bytes(3, "big") + bytes(width(kind) - 3) for n in range(4000)]
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"x": column(values, kind), "i": range(4000)}), path, row_group_size=1000, data_page_size=500, write_batch_size=50,
                   use_dictionary=False, write_page_index=True)
    want = shown(values, kind)

    def scan(session, condition):
        result = session.sql(f"SELECT i FROM t WHERE {condition}").collect(profile=True)
        (op,) = [op for op in result.profile.operators if op["name"] == "ParquetScan"]
        return result.to_arrow()["i"].to_pylist(), op["row_groups_pruned"], op["pages_pruned"]

    with qe.Session() as session:
        session.register("t", path)
        found, groups, pages = scan(session, f"x = {literal(want[2345])}")
        assert (found, groups) == ([2345], 3) and pages > 10
        found, groups, pages = scan(session, f"x >= {literal(want[3990])}")
        assert (found, groups) == (list(range(3990, 4000)), 3) and pages > 10
        assert scan(session, f"x < {literal(want[0])}")[:2] == ([], 4)
        # A bound of another size than the values says nothing about a UUID. As bytes it still has a place in the order.
        edit_statistics(path, "x", lambda statistics, group: statistics.update({MIN: b"\0", MAX: b"\xff" * 2}))
        session.register("t", path)
        found, groups, _ = scan(session, f"x = {literal(want[2345])}")
        assert (found, groups) == ([2345], 0)


def test_an_interval_is_not_just_bytes(tmp_path):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"x": pa.array([bytes(12)], pa.binary(12)), "i": [1]}), path)
    declare_type(path, "x", converted=21)
    with qe.Session() as session:
        session.register("t", path)
        assert rows(session, "SELECT i FROM t") == [(1,)]
        with pytest.raises(NotImplementedError, match=r"column 'x': the type FIXED_LEN_BYTE_ARRAY\(12\) with the annotation INTERVAL"):
            rows(session, "SELECT x FROM t")


@pytest.mark.parametrize("name, length", [("3 bytes", 0), ("3 bytes", -1), ("uuid", 0), ("uuid", 15), ("uuid", 17), ("uuid", 2**31 - 1)])
def test_a_length_that_makes_no_sense(tmp_path, name, length):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"x": column([bytes(width(KINDS[name]))], KINDS[name]), "i": [1]}), path)
    declare_type(path, "x", length=length)
    with qe.Session() as session:
        session.register("t", path)
        assert rows(session, "SELECT i FROM t") == [(1,)]
        with pytest.raises(NotImplementedError, match=rf"column 'x': the type FIXED_LEN_BYTE_ARRAY\({length}\)"):
            rows(session, "SELECT x FROM t")


@pytest.mark.parametrize("dictionary", [False, True])
@pytest.mark.parametrize("length", [1, 2, 4, 1 << 20, 2**31 - 1])
def test_another_length_than_the_values_have(tmp_path, length, dictionary):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"x": pa.array([b"abc", None, b"xyz"], pa.binary(3)), "none": pa.array([None] * 3, pa.binary(3))}), path,
                   use_dictionary=dictionary)
    for name in ("x", "none"):
        declare_type(path, name, length=length)
    with qe.Runtime(cpu_threads=2, memory_limit="8 MiB") as runtime, qe.Session(runtime) as session:
        session.register("t", path)
        for query in ("SELECT x FROM t", "SELECT count(DISTINCT x) FROM t", "SELECT x FROM t WHERE x > X'61'"):
            with pytest.raises(ValueError, match="do not fit its size"):
                rows(session, query)
        assert rows(session, "SELECT none FROM t") == [(None,)] * 3
        assert runtime.stats()["peak_working_bytes"] < 4 << 20 and runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("name", ["3 bytes", "uuid"])
def test_a_dictionary_with_another_number_of_values(tmp_path, name):
    kind = KINDS[name]
    path, size = tmp_path / "t.parquet", width(kind)
    pq.write_table(pa.table({"x": column([bytes(size)] * 2, kind)}), path)
    data = data_page([], [1, 1], b"\x01\x04\x01", 0, 1, encoding=8)  # Entry 1, two times.
    entries = bytes(size) + b"\x01" * size
    replace_pages(path, [[dictionary_page(entries, 2), data]])
    with qe.Runtime(cpu_threads=2, memory_limit="8 MiB") as runtime, qe.Session(runtime) as session:
        assert session.scan_parquet(path).collect().to_arrow()["x"].to_pylist() == shown([b"\x01" * size] * 2, kind)
        for count in (-1, 0, 1, 3, 1 << 20, 2**31 - 1):
            replace_pages(path, [[dictionary_page(entries, count), data]])
            with pytest.raises(ValueError):
                session.scan_parquet(path).collect()
        replace_pages(path, [[dictionary_page(entries[:-1], 2), data]])
        with pytest.raises(ValueError, match="do not fit its size"):
            session.scan_parquet(path).collect()
        assert runtime.stats()["peak_working_bytes"] < 4 << 20


def test_files_that_store_a_column_in_two_ways(tmp_path):
    """Bytes with and without a length of their own, in one table."""
    values = [b"abc", None, b"\0\0\0", b"xyz"]
    pq.write_table(pa.table({"x": pa.array(values, pa.binary(3))}), tmp_path / "1.parquet")
    pq.write_table(pa.table({"x": pa.array([b"", *values], pa.binary())}), tmp_path / "2.parquet")
    with qe.Session() as session:
        session.register("t", str(tmp_path / "*.parquet"))
        assert sorted(rows(session, "SELECT x, count(*) FROM t GROUP BY x"), key=repr) == \
            sorted([(b"", 1), (b"abc", 2), (None, 2), (b"\0\0\0", 2), (b"xyz", 2)], key=repr)


@pytest.mark.parametrize("name", ["3 bytes", "uuid"])
def test_damaged_pages(tmp_path, name):
    kind = KINDS[name]
    path, size = tmp_path / "t.parquet", width(kind)
    pq.write_table(pa.table({"x": column([bytes(size)] * 2, kind)}), path, use_dictionary=False)
    # Two values that share no prefix, as DELTA_BYTE_ARRAY: the first is one byte too long.
    longer = b"\x80\x01\x04\x02\x00\x00\x00\x00\x00\x00" + b"\x80\x01\x04\x02" + bytes([2 * (size + 1), 1, 0, 0, 0, 0])
    for encoding, values, error in ((0, bytes(2 * size - 1), "do not fit its size"), (0, bytes(3 * size), "do not fit its size"),
                                    (9, bytes(2 * size - 1), "do not fit its size"), (7, longer + bytes(2 * size + 1), "another length than its type")):
        replace_pages(path, [[data_page([], [1, 1], values, 0, 1, encoding=encoding)]])
        with qe.Session() as session, pytest.raises(ValueError, match=error):
            session.scan_parquet(path).collect()
