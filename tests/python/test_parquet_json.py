# SPDX-License-Identifier: MIT
"""Columns with the annotation JSON or ENUM read as text, and those with BSON as bytes."""
import os

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from parquet_footer import declare_type

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

# The number of each annotation in a footer: the old and the new one.
JSON, BSON, ENUM = {"converted": 19, "logical": 12}, {"converted": 20, "logical": 13}, {"converted": 4, "logical": 4}


def rows(session, query):
    return [tuple(row.values()) for row in session.sql(query).to_arrow().to_pylist()]


def test_json_is_text(tmp_path):
    path = tmp_path / "t.parquet"
    values = ['{"a": 1}', None, '"é"', "[1, 2]"]
    column = pa.array(values, pa.json_())
    pq.write_table(pa.table({"x": column, "list": pa.ListArray.from_arrays([0, 2, 2, 3, 4], column)}), path)
    with qe.Session() as session:
        session.register("t", path)
        table = session.sql("SELECT * FROM t").to_arrow()
        assert table.schema.types == [pa.string(), pa.list_(pa.string())]
        assert table["x"].to_pylist() == values and table["list"].to_pylist() == [values[:2], [], values[2:3], values[3:]]
        assert rows(session, "SELECT x FROM t WHERE x LIKE '{%'") == [('{"a": 1}',)]
    with duckdb.connect() as db:
        assert db.execute(f"SELECT x FROM '{path}'").fetchall() == [(value,) for value in values]


@pytest.mark.parametrize("which", ["converted", "logical", "both"])
def test_either_annotation_is_enough(tmp_path, which):
    path = tmp_path / "t.parquet"
    values = [b"\x05\0\0\0\0", None, b"{}"]
    for annotation, kind in ((JSON, pa.string()), (BSON, pa.binary()), (ENUM, pa.string())):
        pq.write_table(pa.table({"x": pa.array(values, pa.binary())}), path)
        declare_type(path, "x", **{name: number for name, number in annotation.items() if which in (name, "both")})
        with qe.Session() as session:
            assert session.scan_parquet(path).collect().to_arrow()["x"].equals(pa.chunked_array([pa.array(values, pa.binary()).cast(kind)]))


def test_only_text_has_to_be_utf8(tmp_path):
    path = tmp_path / "t.parquet"
    for annotation in (BSON, JSON, ENUM):
        pq.write_table(pa.table({"x": pa.array([b"\xff\xfe"], pa.binary())}), path)
        declare_type(path, "x", **annotation)
        with qe.Session() as session:
            if annotation is BSON:
                assert session.scan_parquet(path).collect().to_arrow()["x"].to_pylist() == [b"\xff\xfe"]
            else:
                with pytest.raises(ValueError, match='"x" has a string that is not valid UTF-8'):
                    session.scan_parquet(path).collect()


def test_annotations_that_do_not_agree(tmp_path):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"x": pa.array([b"{}"], pa.binary())}), path)
    declare_type(path, "x", converted=BSON["converted"], logical=JSON["logical"])
    with qe.Session() as session, pytest.raises(NotImplementedError, match="column 'x': the type BYTE_ARRAY"):
        session.scan_parquet(path)
