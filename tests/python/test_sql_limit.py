"""LIMIT with expressions in Python, as a stream, and in a profile. The answers are in tests/sql_templates/limits.py."""
import pyarrow as pa
import pytest
import quixote as qe

# The text of row 40 is no number. The metadata is what a table from pandas has, and every stage must hand it on.
T = pa.table([pa.array(range(100), pa.int64()), [k % 10 for k in range(100)], ["x" if k == 40 else str(k) for k in range(100)]],
             schema=pa.schema([pa.field("i", pa.int64(), metadata={"of": "field"}), ("g", pa.int64()), ("s", pa.string())], metadata={"pandas": "{}"}))


@pytest.fixture
def session():
    with qe.Session() as opened:
        opened.register("t", T)
        yield opened


def rows(result):
    return [tuple(row.values()) for row in pa.table(result).to_pylist()]


def test_a_limit_reaches_the_sort_below_a_select_list(session):
    result = session.sql("SELECT upper(s) AS u FROM (SELECT s, i FROM t ORDER BY g, i) q LIMIT 3").collect(profile=True)
    assert rows(result) == [("0",), ("10",), ("20",)]
    assert "TopK" in [op["name"] for op in result.profile.operators]


def test_the_same_with_expressions_in_python(session):
    query = session.sql("SELECT * FROM t").select(qe.col("s").cast(qe.Type.int32).alias("n"), "i")
    assert rows(query.limit(2, offset=41).collect()) == [(41, 41), (42, 42)]
    assert rows(query.limit(30).filter(qe.col("n") > 27).collect()) == [(28, 28), (29, 29)]
    with query.limit(40).stream() as stream:
        assert rows(stream) == [(i, i) for i in range(40)]
    with pytest.raises(ValueError, match="a string cannot be converted"):
        query.limit(41).collect()
