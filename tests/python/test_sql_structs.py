# SPDX-License-Identifier: MIT
"""Structs of Arrow tables and of the Python API. tests/sql_templates/struct_stars.py and struct_keys.py have what SQL answers."""
import pyarrow as pa
import pytest
import quixote as qe

TABLE = pa.table({"x": pa.array([1, 1, 2, None, None, 2], pa.int64()), "y": ["a", "a", "b", None, None, None], "v": pa.array([1, 2, 3, 4, 5, 6], pa.int64())})


def test_the_fields_of_an_arrow_struct():
    # Fields without a NULL have no bitmap of their own, and a slice begins later in their buffers.
    kind = pa.struct([("a", pa.int32()), ("b", pa.string()), ("c", pa.float64())])
    for values in ([{"a": i, "b": f"text {i}", "c": i / 2} for i in range(20)], [None if i % 5 == 2 else {"a": i, "b": None, "c": i / 2} for i in range(20)]):
        for first in (0, 3):
            with qe.Session() as session:
                session.register("t", pa.table({"s": pa.array(values, kind)}).slice(first))
                result = pa.table(session.sql("SELECT s.* FROM t").collect())
                result.validate(full=True)
                assert result.to_pylist() == [value or {"a": None, "b": None, "c": None} for value in values[first:]]


def test_a_star_needs_fields_that_differ_in_more_than_their_case():
    # SQL cannot write such a struct. DuckDB gives the first field twice.
    with qe.Session() as session:
        session.register("both", pa.table({"s": pa.array([{"a": 1, "A": "x"}], pa.struct([("a", pa.int32()), ("A", pa.string())]))}))
        with pytest.raises(NotImplementedError, match=r"s\.\* is not supported for a struct with the fields 'a' and 'A', which differ only in case"):
            session.sql("SELECT s.* FROM both")


def test_a_struct_as_a_key_is_never_null():
    with qe.Session() as session:
        session.register("t", TABLE)
        field = pa.table(session.sql("SELECT {'a': x, 'b': y} AS k, count(*) AS n FROM t GROUP BY 1").collect()).schema.field("k")
        assert field.type == pa.struct({"a": pa.int64(), "b": pa.string()}) and not field.nullable


def test_python_groups_by_a_struct():
    with qe.Session() as session:
        key = qe.struct_(a=qe.col("x"), b=qe.col("y")).alias("k")
        result = pa.table(session.from_arrow(TABLE).group_by(key).agg(qe.col("v").sum().alias("total")).collect())
        assert sorted(((row["k"]["a"], row["k"]["b"]), row["total"]) for row in result.to_pylist() if row["k"]["b"]) == [((1, "a"), 3), ((2, "b"), 3)]
        assert {row["k"]["a"]: row["total"] for row in result.to_pylist() if row["k"]["b"] is None} == {2: 6, None: 9}
        # The plan has a column for each field, with names of its own.
        names = {"x": "_field_1", "y": "y", "v": "_field_0"}
        renamed = session.from_arrow(TABLE.rename_columns(names)).group_by(qe.struct_(a=qe.col("_field_1"), b=qe.col("y")).alias("k"), qe.col("_field_1"))
        again = pa.table(renamed.agg(qe.col("_field_0").sum().alias("_field_0")).collect())
        assert again.column_names == ["k", "_field_1", "_field_0"]
        assert sorted(map(repr, zip(again["k"].to_pylist(), again["_field_0"].to_pylist()))) == sorted(map(repr, zip(result["k"].to_pylist(), result["total"].to_pylist())))
        assert again["_field_1"].to_pylist() == [key["a"] for key in again["k"].to_pylist()]
