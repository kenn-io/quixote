"""Parquet columns of FLOAT16, which read as FLOAT, and columns of a program that has a type for NULL alone."""
import os
import struct

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

# Every number that there is, in an order that puts far ones side by side.
BITS = [i * 40_503 % 65_536 for i in range(65_536)]


def halves(bits):
    return pa.array(bits, pa.uint16()).view(pa.float16())


def read(path):
    with qe.Session() as session:
        return session.scan_parquet(path).collect().to_arrow()


@pytest.mark.parametrize("page", ["1.0", "2.0"])
@pytest.mark.parametrize("nulls", [False, True])
@pytest.mark.parametrize("encoding", ["dictionary", "PLAIN", "BYTE_STREAM_SPLIT"])
def test_every_half_float(tmp_path, encoding, nulls, page):
    bits = [None if nulls and i % 5 == 3 else b for i, b in enumerate(BITS)]
    column = halves(bits)
    options = {"use_dictionary": True} if encoding == "dictionary" else {"use_dictionary": False, "column_encoding": {"h": encoding}}
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"h": column, "i": range(len(bits))}), path, data_page_version=page, row_group_size=20_000, data_page_size=8192, **options)
    back = read(path)["h"].combine_chunks()
    assert back.type == pa.float32()
    # The same numbers, as Python knows them, and the same bits. A NaN keeps its sign and stays one.
    numbers = [None if b is None else struct.unpack("<e", struct.pack("<H", b))[0] for b in bits]
    got = back.to_pylist()
    assert [i for i, (g, n) in enumerate(zip(got, numbers)) if g != n and not (n != n and g != g)] == []
    signs = back.view(pa.uint32()).to_pylist()
    assert all(s is None or s >> 31 == b >> 15 for s, b in zip(signs, bits))


def test_inside_nested_values(tmp_path):
    items = halves([0x3E00, None, 0xC000, 0x0001])
    table = pa.table({"list": pa.ListArray.from_arrays([0, 3, 3, 4], items),
                      "struct": pa.StructArray.from_arrays([items.slice(1), pa.nulls(3)], ["h", "n"]),
                      "nulls": pa.ListArray.from_arrays([0, 2, 2, 3], pa.nulls(3))})
    path = tmp_path / "t.parquet"
    pq.write_table(table, path)
    assert read(path).to_pylist() == table.to_pylist()


def test_conditions_and_statistics(tmp_path):
    """Sorted numbers, so that the statistics rule out most row groups. The last group has a NaN."""
    ordered = sorted((b for b in range(65_536) if b & 0x7FFF <= 0x7C00), key=lambda b: struct.unpack("<e", struct.pack("<H", b))[0])
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"h": halves([*ordered, 0x7E00, None]), "i": range(len(ordered) + 2)}), path, row_group_size=4096, write_page_index=True)
    # For DuckDB, a NaN is larger than all numbers too.
    with qe.Session() as session, duckdb.connect() as db:
        session.register("t", path)
        for text in ("h > 60000", "h < -65000", "h = 1.5", "h = 0", "h >= 0", "h BETWEEN 1 AND 1.01", "h IS NULL", "h > 65504", "h < -65504", "h IN (0.5, -2)"):
            query = f"SELECT count(*) AS n, sum(i) AS s, min(h) AS low FROM {{}} WHERE {text}"
            assert tuple(session.sql(query.format("t")).to_arrow().to_pylist()[0].values()) == db.execute(query.format(f"'{path}'")).fetchone(), text
        assert session.sql("SELECT min(h) AS a, count(h) AS n FROM t").to_arrow().to_pylist() == [{"a": float("-inf"), "n": len(ordered) + 1}]
        result = session.sql("SELECT count(*) AS n FROM t WHERE h BETWEEN 1 AND 1.01").collect(profile=True)
        (scan,) = [op for op in result.profile.operators if op["name"] == "ParquetScan"]
        assert scan["row_groups_pruned"] >= 14


def test_a_column_of_nulls(tmp_path):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"n": pa.nulls(5000), "i": range(5000)}), path, row_group_size=1500)
    back = read(path)
    # As an untyped NULL in SQL.
    with qe.Session() as session:
        assert back.schema.field("n").type == session.sql("SELECT NULL AS n").to_arrow().schema.field("n").type == pa.int32()
        assert back["n"].null_count == 5000 and back["i"].to_pylist() == list(range(5000))
        session.register("t", path)
        got = session.sql("SELECT count(*) AS c, count(n) AS n, max(n) AS m, sum(coalesce(n, 2)) AS s FROM t WHERE n IS NULL AND i >= 1000").to_arrow()
        assert got.to_pylist() == [{"c": 4000, "n": 0, "m": None, "s": 8000}]
        assert session.sql("SELECT count(*) AS c FROM t WHERE n = 1 OR n IS NOT NULL").to_arrow()["c"].to_pylist() == [0]
