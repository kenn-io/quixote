# SPDX-License-Identifier: MIT
"""MAP {key: value} in Python: its Arrow type, and parameters in it. What it answers is in tests/sql_templates/maps.py."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


def test_arrow_type():
    lists = pa.table({"ks": [["a"], None], "vs": pa.array([[1], None], pa.large_list(pa.int64()))})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        types = pa.table(session.sql("SELECT MAP {'a': 1} AS x, MAP {} AS y, MAP(ks, vs) AS z FROM t", tables={"t": lists}).collect()).schema.types
    assert types == [pa.map_(pa.string(), pa.int64()), pa.map_(pa.int32(), pa.int32()), pa.map_(pa.string(), pa.int64())]
    assert not types[0].key_field.nullable and types[0].item_field.nullable


def test_parameters():
    dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        assert cursor.adbc_prepare("SELECT MAP {'a': 1.5, 'b': ?}['b'] AS x").types == [pa.decimal128(2, 1)]
        cursor.execute("SELECT MAP {?: 1, 'b': 2}[?] AS x, cardinality(MAP {1: ?}) AS n", ("a", "a", None))
        assert cursor.fetchall() == [(1, 1)]
        with pytest.raises(dbapi.Error, match="a key of a map cannot be NULL"):
            cursor.execute("SELECT MAP {?: 1, 'b': 2} AS x", (None,)).fetchall()
